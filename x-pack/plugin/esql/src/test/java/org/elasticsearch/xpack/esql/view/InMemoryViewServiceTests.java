/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.view;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.ConfigurationTestUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.LetResolver;
import org.elasticsearch.xpack.esql.analysis.PlanSize;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.Federation;
import org.elasticsearch.xpack.esql.expression.function.scalar.math.Abs;
import org.elasticsearch.xpack.esql.inference.InferenceSettings;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.optimizer.LogicalVerifier;
import org.elasticsearch.xpack.esql.parser.AbstractStatementParserTests;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.parser.QueryParams;
import org.elasticsearch.xpack.esql.plan.EsqlStatement;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.BranchIdentity;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.EsRelationSerializationTests;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedEqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.ViewShadowRelation;
import org.elasticsearch.xpack.esql.plan.logical.ViewSubquery;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.hamcrest.BaseMatcher;
import org.hamcrest.Description;
import org.hamcrest.Matcher;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.regex.Pattern;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.equalToIgnoringIds;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.reservedColumnNameWarning;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;

public class InMemoryViewServiceTests extends AbstractStatementParserTests {
    private static final InferenceSettings EMPTY_INFERENCE_SETTINGS = new InferenceSettings(Settings.EMPTY);

    static InMemoryViewService viewService;
    static InMemoryViewResolver viewResolver;
    QueryParams queryParams = new QueryParams();
    ProjectId projectId = ProjectId.DEFAULT;

    @BeforeClass
    public static void setup() {
        viewService = InMemoryViewService.makeViewService();
        viewResolver = viewService.getViewResolver();
    }

    @AfterClass
    public static void afterTearDown() {
        viewService.close();
    }

    @Before
    public void setupTest() {
        viewService.clearAllViewsAndIndices();
        for (String idx : List.of("emp", "emp1", "emp2", "emp3", "logs")) {
            addIndex(idx);
        }
    }

    @SuppressWarnings("DataFlowIssue")
    public void testPutGet() {
        addView("view1", "FROM emp");
        addView("view2", "FROM view1");
        addView("view3", "FROM view2");
        assertThat(viewService.get(projectId, "view1").query(), equalTo("FROM emp"));
        assertThat(viewService.get(projectId, "view2").query(), equalTo("FROM view1"));
        assertThat(viewService.get(projectId, "view3").query(), equalTo("FROM view2"));
    }

    /**
     * Column names starting with {@code _} in a view's definition warn when the view is stored, where its author sees it, and not
     * when a query reads from the view.
     */
    public void testPutViewWarnsAboutReservedColumnNames() {
        addView("v", "FROM emp | EVAL _x = 1");
        assertWarnings(reservedColumnNameWarning(1, 17, "_x"));
        replaceViews(query("FROM v"));
        ensureNoWarnings();
    }

    public void testReplaceView() {
        addView("view1", "FROM emp");
        addView("view2", "FROM view1");
        addView("view3", "FROM view2");
        LogicalPlan plan = query("FROM view3");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp")));
    }

    public void testViewExclusion() {
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        LogicalPlan plan = query("FROM view*, -view2");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp1")));
    }

    /**
     * Reproduces <a href="https://github.com/elastic/elasticsearch/issues/147863">#147863</a>.
     * A view that is explicitly included and then explicitly excluded alongside another concrete
     * index must not leak the literal view name into the downstream pattern. Before the fix,
     * {@code stripValidConcreteViewExclusions} removed {@code -view-x} but left {@code view-x}
     * in the pattern, causing an {@code IndexNotFoundException("no such index [view-x]")} at
     * search-shards time because the strict options there cannot resolve a view name.
     */
    public void testViewIncludeAndExcludeAlongsideConcreteIndex() {
        addView("view-x", "FROM emp1");
        LogicalPlan plan = query("FROM emp2,view-x,-view-x");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp2")));
    }

    /**
     * Reproduces <a href="https://github.com/elastic/elasticsearch/issues/147863">#147863</a>
     * (wildcard-exclusion variant). A view that is explicitly included and then excluded via a
     * wildcard alongside another concrete index must not leak the literal view name downstream.
     * The wildcard exclusion {@code -view-*} is preserved because it may also match concrete
     * indices; only the positive view-name inclusion is removed.
     */
    public void testViewIncludeAndWildcardExcludeAlongsideConcreteIndex() {
        addView("view-x", "FROM emp1");
        LogicalPlan plan = query("FROM emp2,view-x,-view-*");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp2,-view-*")));
    }

    public void testExclusionWithRemainingIndexMatch() {
        addView("logs-nginx", "FROM logs-1 | WHERE logs.type == nginx");
        addIndex("logs-1");
        LogicalPlan plan = query("FROM logs*, -logs-nginx");
        assertThat(replaceViews(plan), matchesPlan(query("FROM logs*")));
    }

    public void testExclusionWithDuplicateViewWildcard() {
        addView("logs-1", "FROM emp | WHERE logs.type == nginx");
        LogicalPlan plan = query("FROM logs-*,-logs-1,logs-*");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp | WHERE logs.type == nginx")));
    }

    public void testExclusionWithDuplicateViewWildcardAndRemainingIndex() {
        addView("logs-1", "FROM emp | WHERE logs.type == nginx");
        addIndex("logs-2");
        LogicalPlan plan = query("FROM logs-*,-logs-1,logs-*");
        LogicalPlan rewritten = replaceViews(plan);
        assertThat(rewritten, instanceOf(UnionAll.class));
        List<LogicalPlan> subqueries = rewritten.children();
        assertThat(subqueries.size(), equalTo(2));
        assertThat(
            subqueries,
            containsInAnyOrder(matchesPlan(query("FROM logs-*,logs-*")), matchesPlan(query("FROM emp | WHERE logs.type == nginx")))
        );
    }

    public void testViewBodyWithExclusionCombined() {
        addView("safe-logs", "FROM logs*,-logs-secret");
        addIndex("logs-public");
        addIndex("logs-secret");
        LogicalPlan plan = query("FROM safe-logs,logs-secret");
        // The view body's -logs-secret exclusion stays scoped to the view — it must not widen
        // onto the sibling outer pattern "logs-secret", which explicitly asks to include it.
        assertThat(replaceViews(plan), matchesPlan(query("FROM (FROM logs*,-logs-secret),(FROM logs-secret)")));
    }

    public void testExclusionWithNoRemainingIndexMatch() {
        addView("logs-nginx", "FROM logs | WHERE logs.type == nginx");
        LogicalPlan plan = query("FROM logs*, -logs-nginx");
        assertThat(replaceViews(plan), matchesPlan(query("FROM logs*")));
    }

    public void testExclusionPreservedForIndexResolution() {
        addView("logs1", "FROM logs2");
        addIndex("logs2");
        addIndex("logs3");
        LogicalPlan plan = query("FROM logs*,-logs3");
        // The view source (logs2) must remain as a separate branch from the wildcard pattern (logs*,-logs3)
        // because logs* also matches logs2 directly — merging would deduplicate logs2 and lose one copy.
        // The exclusion -logs3 is preserved in the wildcard branch for correct index resolution.
        assertThat(replaceViews(plan), matchesPlan(query("FROM (FROM logs2), logs*,-logs3")));
    }

    /**
     * Exclusion patterns must be preserved at their original position in the unresolved-pattern
     * list, not appended after positive patterns. Pattern order matters because
     * {@code IndexAbstractionResolver} processes exclusions against prior accumulated state —
     * reordering {@code -*-view-*} from before {@code data-view-*} to after it changes the
     * semantics (the exclusion would now strip {@code data-view-*} matches from the result).
     * <p>
     * {@code match-nothing-*} is dropped here because its expansion is empty+SUCCESS in the
     * null-fallback path. In the security-enabled path it would be NOT_VISIBLE and preserved,
     * but the exclusion-order bug exists on either path.
     */
    public void testExclusionPreservesOriginalOrder() {
        addIndex("data-index-origin");
        addIndex("data-view-extra");
        addView("data-view-origin", "FROM data-index-origin");
        LogicalPlan plan = query("FROM match-nothing-*,-*-view-*,data-view-*");
        assertThat(replaceViews(plan), matchesPlan(query("FROM (FROM -*-view-*,data-view-*),(FROM data-index-origin)")));
    }

    /**
     * A view body's exclusion must stay scoped to its own body. When the body is a simple
     * {@link UnresolvedRelation} containing an exclusion, it must not be merged with sibling or
     * outer {@link UnresolvedRelation}s, because the merge concatenates patterns into one
     * {@link UnresolvedRelation} and widens the scope of the exclusion to everything in the
     * combined pattern list.
     * <p>
     * Real-world failure (ServerlessCrossProjectEsqlIT):
     * <pre>
     *   indices: index-a1, index-a2, index-b1, index-b2
     *   view data-view = FROM index-b*,-*2        (scopes to index-b*, excludes index-b2)
     *   query: FROM index-a*,data-view            (expects index-a1, index-a2, index-b1)
     * </pre>
     * Before the fix the resolver merged into {@code UnresolvedRelation(index-a*,index-b*,-*2)}
     * so the view body's {@code -*2} excluded {@code index-a2} as well, producing only
     * {@code a1, b1}.
     */
    public void testViewBodyExclusionNotLeakedToOuter() {
        addIndex("index-a1");
        addIndex("index-a2");
        addIndex("index-b1");
        addIndex("index-b2");
        addView("data-view", "FROM index-b*,-*2");
        LogicalPlan plan = query("FROM index-a*,data-view");
        assertThat(replaceViews(plan), matchesPlan(query("FROM (FROM index-a*),(FROM index-b*,-*2)")));
    }

    public void testOuterExclusionNotAppliedToViewBody() {
        addIndex("view-index");
        addIndex("test-index");
        addView("test-view", "FROM view-index");
        LogicalPlan plan = query("FROM test-*,-view-index");
        assertThat(replaceViews(plan), matchesPlan(query("FROM (FROM view-index),(FROM test-*,-view-index)")));
    }

    public void testOuterConcreteExclusionNotAppliedToViewBody() {
        addIndex("emp1");
        addIndex("emp2");
        addView("view1", "FROM emp1");
        LogicalPlan plan = query("FROM emp2,view1,-emp1");
        assertThat(replaceViews(plan), matchesPlan(query("FROM (FROM emp1),(FROM emp2,-emp1)")));
    }

    /**
     * Reproduces the bug where an inner view's exclusion leaks to an outer view's sibling indices
     * across multiple levels of nesting.
     * <p>
     * Setup (views compose by exact name — a wildcard inside a view body only matches indices, see
     * {@code SETTINGS_SCOPED_AT_VIEW_BOUNDARIES}):
     * <pre>
     *   indices:    index-1-a, index-1-b, index-2-a, index-2-b,
     *               view-1-r-a, view-1-r-b, view-2-r-a, view-2-r-b
     *   view-2-l:   FROM index-2-*,-*a                   (resolves to index-2-b)
     *   view-1-l:   FROM view-2-l,view-2-r-*,index-1-*,-*b (composes view-2-l; excludes *b)
     *   view-0-l:   FROM view-1-l,view-1-r-*
     * </pre>
     * Query: {@code FROM view-0-l}
     * <p>
     * The {@code -*b} exclusion in {@code view-1-l}'s body must stay scoped to {@code view-1-l} —
     * it must not leak to the outer {@code view-0-l} and cause {@code view-1-r-b} to be excluded.
     * <p>
     * The single-level case is covered by {@link #testViewBodyExclusionNotLeakedToOuter}. In the
     * nested case the view-flattening path in {@code ViewResolver.tryFlattenBranchPlan} would
     * lift the inner BranchPlan's entries (BranchPlan extends UnionAll extends MergePlan, which
     * triggers the merge-flattening branch) and then merge their bare {@link UnresolvedRelation}s
     * with sibling outer {@link UnresolvedRelation}s, re-widening the exclusion's scope. The fix
     * wraps exclusion-bearing {@link UnresolvedRelation}s in a ViewSubquery before lifting so the
     * subsequent merge step leaves them alone.
     */
    public void testViewBodyExclusionNotLeakedThroughNestedViews() {
        addIndex("index-1-a");
        addIndex("index-1-b");
        addIndex("index-2-a");
        addIndex("index-2-b");
        addIndex("view-1-r-a");
        addIndex("view-1-r-b");
        addIndex("view-2-r-a");
        addIndex("view-2-r-b");
        addView("view-2-l", "FROM index-2-*,-*a");
        addView("view-1-l", "FROM view-2-l,view-2-r-*,index-1-*,-*b");
        addView("view-0-l", "FROM view-1-l,view-1-r-*");
        LogicalPlan plan = query("FROM view-0-l");
        // The inner -*b exclusion must stay scoped to view-1-l's body, not widen to view-0-l's
        // sibling view-1-r-* indices. Each scope-carrying UnresolvedRelation stays in its own branch.
        assertThat(replaceViews(plan), matchesPlan(query("FROM (FROM view-1-r-*),(FROM index-2-*,-*a),(FROM view-2-r-*,index-1-*,-*b)")));
    }

    /**
     * A user-written subquery inside a view body carries its own scope. When its parent view is
     * composed with sibling outer patterns, the subquery's exclusion must not widen to the outer
     * patterns.
     * <p>
     * Without the fix in {@code tryFlattenBranchPlan}'s merge-child branch, the inner subquery's
     * {@code -*b} would merge with the outer {@code inner-b} pattern and wrongly exclude it.
     */
    public void testUserSubqueryExclusionInViewBodyDoesNotLeakToOuter() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        addIndex("outer-a");
        addIndex("outer-b");
        addIndex("inner-a");
        addIndex("inner-b");
        addView("my_view", "FROM outer-*, (FROM inner-*,-*b)");
        LogicalPlan plan = query("FROM my_view, inner-b");
        // The -*b in the inner subquery must only exclude -*b from matches of inner-*, not from the
        // outer inner-b pattern. Each scope-carrying UnresolvedRelation stays in its own branch.
        // The lifted view-body pattern outer-* is a bare relation piece, so it keeps its bare-index
        // identity through the lift (see the bare-piece exception in ViewCompaction's inner-union
        // lift); the sibling inner-b is the merge accumulator and the merged relation reads
        // inner-b,outer-*.
        assertThat(replaceViews(plan), matchesPlan(query("FROM (FROM inner-b,outer-*),(FROM inner-*,-*b)")));
    }

    public void testExclusionMultipleViews() {
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        addView("view3", "FROM emp3");
        LogicalPlan plan = query("FROM view*, -view1, -view3");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp2")));
    }

    public void testExclusionAllViews() {
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        LogicalPlan plan = query("FROM view*, -view1, -view2");
        assertThat(replaceViews(plan), matchesPlan(query("FROM view*")));
    }

    public void testExclusionKeepingViewWithPipeBody() {
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2 | WHERE emp.age > 30");
        LogicalPlan plan = query("FROM view*, -view1");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp2 | WHERE emp.age > 30")));
    }

    public void testExclusionWithWildcardExclusionPattern() {
        addView("view_a1", "FROM emp1");
        addView("view_a2", "FROM emp2");
        addView("view_b1", "FROM emp3");
        LogicalPlan plan = query("FROM view_*, -view_a*");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp3")));
    }

    public void testExclusionPreservesNestedViewReference() {
        addView("view_inner", "FROM emp1");
        addView("view_outer", "FROM view_inner");
        LogicalPlan plan = query("FROM view_*, -view_inner");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp1")));
    }

    public void testExclusionWithMultiplePipeBodies() {
        addView("view1", "FROM emp1 | WHERE emp.age > 30");
        addView("view2", "FROM emp2 | WHERE emp.age < 40");
        addView("view3", "FROM emp3 | WHERE emp.salary > 50000");
        LogicalPlan plan = query("FROM view*, -view2");
        LogicalPlan rewritten = replaceViews(plan);
        assertThat(rewritten, instanceOf(UnionAll.class));
        List<LogicalPlan> subqueries = rewritten.children();
        assertThat(subqueries.size(), equalTo(2));
        assertThat(
            subqueries,
            containsInAnyOrder(
                matchesPlan(query("FROM emp1 | WHERE emp.age > 30")),
                matchesPlan(query("FROM emp3 | WHERE emp.salary > 50000"))
            )
        );
    }

    public void testExclusionWithMatchingIndexAndViewExclusion() {
        addIndex("viewX");
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        LogicalPlan plan = query("FROM view*, -view2");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp1,view*")));
    }

    public void testExclusionAllViewsWithIndex() {
        addIndex("viewX");
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        LogicalPlan plan = query("FROM view*, -view1, -view2");
        assertThat(replaceViews(plan), matchesPlan(query("FROM view*")));
    }

    public void testWildcardMatchingViewAndDatasetKeepsPattern() {
        addView("view1", "FROM emp1");
        viewService.addDataset(projectId, "view_ds");
        LogicalPlan plan = query("FROM view*");
        // The wildcard also matches a dataset (in case data federation is enabled),
        // so it must survive for DatasetResolver instead of being resolved by view1 only.
        String expected = Federation.isAvailable(Settings.EMPTY) ? "FROM emp1,view*" : "FROM emp1";
        assertThat(replaceViews(plan, true, true), matchesPlan(query(expected)));
    }

    public void testWildcardMatchingViewAndDatasetWithDatasetWildcardsOff() {
        addView("view1", "FROM emp1");
        viewService.addDataset(projectId, "view_ds");
        LogicalPlan plan = query("FROM view*");
        assertThat(replaceViews(plan, true, false), matchesPlan(query("FROM emp1")));
    }

    public void testWildcardMatchingViewAndExcludedDataset() {
        addView("view1", "FROM emp1");
        viewService.addDataset(projectId, "view_ds");
        LogicalPlan plan = query("FROM view*,-view_ds");
        assertThat(replaceViews(plan, true, true), matchesPlan(query("FROM emp1")));
    }

    public void testWildcardMatchingOnlyDatasetDoesNotAffectViews() {
        addView("view1", "FROM emp1");
        viewService.addDataset(projectId, "other_ds");
        LogicalPlan plan = query("FROM view*");
        assertThat(replaceViews(plan, true, true), matchesPlan(query("FROM emp1")));
    }

    public void testWildcardMatchingViewAndDatasetWithFederationUnavailable() {
        try (
            InMemoryViewService customViewService = viewService.withSettings(
                Settings.builder().put(Federation.FEDERATION_ENABLED.getKey(), false).build()
            )
        ) {
            customViewService.addIndex(projectId, "emp1");
            addView("view1", "FROM emp1", customViewService);
            customViewService.addDataset(projectId, "view_ds");
            PlainActionFuture<ViewResolver.ViewResolutionResult> future = new PlainActionFuture<>();
            customViewService.getViewResolver()
                .replaceViews(query("FROM view*"), null, true, true, this::parse, ViewBoundaryPreservation.NONE, future);
            assertThat(COMPACTION.apply(future.actionGet().plan()), matchesPlan(query("FROM emp1")));
        } catch (Exception e) {
            throw new AssertionError("unexpected exception", e);
        }
    }

    public void testExclusionNonExistingResource() {
        addIndex("viewX");
        addView("view1", "FROM emp1");
        LogicalPlan plan = query("FROM view*, -donotexist");
        assertThat(replaceViews(plan), matchesPlan(query("FROM (FROM emp1),(FROM view*,-donotexist)")));
    }

    public void testFailureSelector() {
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        LogicalPlan plan = query("FROM view*::failures");
        assertThat(replaceViews(plan), matchesPlan(query("FROM view*::failures")));
    }

    public void testConcreteFailureSelector() {
        addView("view1", "FROM emp1");
        LogicalPlan plan = query("FROM view1::failures");
        assertThat(replaceViews(plan), matchesPlan(query("FROM view1::failures")));
    }

    public void testDataSelector() {
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        addIndex("view3");
        LogicalPlan plan = query("FROM view*::data");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp1,emp2,view*::data")));
    }

    public void testConcreteDataSelector() {
        addView("view1", "FROM emp1");
        LogicalPlan plan = query("FROM view1::data");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp1")));
    }

    public void testCCSRemoteWildcardNotResolvedAsView() {
        addView("view1", "FROM emp1");
        LogicalPlan plan = query("FROM *:view1");
        assertThat(replaceViews(plan), matchesPlan(query("FROM *:view1")));
    }

    public void testCCSExpressionNotResolvedAsView() {
        addIndex("remote:view1");
        addView("view1", "FROM emp1");
        LogicalPlan plan = query("FROM remote:view1, view1");
        assertThat(replaceViews(plan), matchesPlan(query("FROM remote:view1,emp1")));
    }

    public void testCCSWildcardNotResolvedAsView() {
        addView("view1", "FROM emp1");
        LogicalPlan plan = query("FROM remote:view*");
        assertThat(replaceViews(plan), matchesPlan(query("FROM remote:view*")));
    }

    public void testCCSRemoteExclusionExpressionNotResolvedAsView() {
        addView("view1", "FROM emp1");
        LogicalPlan plan = query("FROM remote:view*,-remote:view1");
        assertThat(replaceViews(plan), matchesPlan(query("FROM remote:view*,-remote:view1")));
    }

    public void testReplaceViewPlans() {
        addView("view1", "FROM emp | WHERE emp.age > 30");
        addView("view2", "FROM view1 | WHERE emp.age < 40");
        addView("view3", "FROM view2 | WHERE emp.salary > 50000");
        LogicalPlan plan = query("FROM view3");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp | WHERE emp.age > 30 | WHERE emp.age < 40 | WHERE emp.salary > 50000")));
    }

    public void testReplaceViews() {
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        addView("view3", "FROM emp3");
        LogicalPlan plan = query("FROM view1, view2, view3");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp1, emp2, emp3")));
    }

    public void testReplaceViewsPlans() {
        addView("view1", "FROM emp1 | WHERE emp.age > 30");
        addView("view2", "FROM emp2 | WHERE emp.age < 40");
        addView("view3", "FROM emp3 | WHERE emp.salary > 50000");
        LogicalPlan plan = query("FROM view1, view2, view3");
        LogicalPlan rewritten = replaceViews(plan);
        assertThat(rewritten, matchesPlan(query("""
            FROM
            (FROM emp1 | WHERE emp.age > 30),
            (FROM emp2 | WHERE emp.age < 40),
            (FROM emp3 | WHERE emp.salary > 50000)""")));
    }

    public void testReplaceViewsInForkMultipleBranches() {
        addView("view1", "FROM emp | WHERE emp.age > 25");
        LogicalPlan plan = query("FROM view1 | FORK (WHERE emp.age < 50) (WHERE emp.age > 35) (STATS count = COUNT(*))");
        Fork fork = (Fork) replaceViews(plan);
        List<LogicalPlan> children = fork.children();
        assertThat(children.size(), equalTo(3));

        List<LogicalPlan> branches = children.stream().map(c -> as(c, Eval.class).child()).toList();
        assertThat(withoutViewWrappers(branches.get(0)), equalToIgnoringIds(query("FROM emp | WHERE emp.age > 25 | WHERE emp.age < 50")));
        assertThat(withoutViewWrappers(branches.get(1)), equalToIgnoringIds(query("FROM emp | WHERE emp.age > 25 | WHERE emp.age > 35")));
        assertThat(
            withoutViewWrappers(branches.get(2)),
            equalToIgnoringIds(query("FROM emp | WHERE emp.age > 25 | STATS count = COUNT(*)"))
        );
    }

    /**
     * Strips {@link ViewSubquery} nodes just like the Analyzer does. For simpler test assertions
     */
    private static LogicalPlan withoutViewWrappers(LogicalPlan plan) {
        return plan.transformDown(ViewSubquery.class, UnaryPlan::child);
    }

    public void testReplaceViewsWildcard() {
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        addView("view3", "FROM emp3");
        LogicalPlan plan = query("FROM view*");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp1, emp2, emp3")));
    }

    public void testReplaceViewsWildcardAll() {
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        addView("view3", "FROM emp3");
        LogicalPlan plan = query("FROM *");
        // The * wildcard is preserved because concrete indices from setupTest() (emp, emp1, emp2, emp3, logs)
        // also match *, so hasNonView=true and * passes through for later field caps resolution.
        // The view sources (emp1, emp2, emp3) are kept as a separate branch from the wildcard * because
        // * also matches emp1/emp2/emp3 directly — merging would deduplicate those indices and collapse
        // what should be two independent data copies (one from the view, one from the direct index) into one.
        assertThat(replaceViews(plan), matchesPlan(query("FROM *, (FROM emp1,emp2,emp3)")));
    }

    public void testReplaceViewsWildcardAllNoReferencedIndices() {
        addView("view1", "ROW a = 1");
        addView("view2", "ROW a = 2");
        addView("view3", "ROW a = 3");
        LogicalPlan plan = query("FROM *");
        LogicalPlan rewritten = replaceViews(plan);
        // We cannot express the expected plan using subqueries because they only accept FROM commands, so we check its structure instead
        assertThat(rewritten, instanceOf(BranchPlan.class));
        List<LogicalPlan> subqueries = rewritten.children();
        assertThat(subqueries.size(), equalTo(4));
        assertThat(
            subqueries,
            containsInAnyOrder(
                matchesPlan(query("FROM *")),
                matchesPlan(query("ROW a = 1")),
                matchesPlan(query("ROW a = 2")),
                matchesPlan(query("ROW a = 3"))
            )
        );
    }

    public void testReplaceViewsIndexWildcardAll() {
        addIndex("emp");
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        addView("view3", "FROM emp3");
        LogicalPlan plan = query("FROM *");
        // Same as testReplaceViewsWildcardAll: the view sources are kept separate from the wildcard
        // because * also covers emp1/emp2/emp3 directly.
        assertThat(replaceViews(plan), matchesPlan(query("FROM *, (FROM emp1,emp2,emp3)")));
    }

    public void testReplaceViewsWildcardWithIndex() {
        addIndex("viewX");
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        addView("view3", "FROM emp3");
        LogicalPlan plan = query("FROM view*");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp1,emp2,emp3,view*")));
    }

    /**
     * A wildcard exclusion is a wildcard like any other: with {@code wildcards_match_views} off, it matches no view and so excludes
     * none, not even one that is named exactly. This is also what holds inside every view body, whatever the caller SET.
     */
    public void testWildcardsMatchViewsFalseWildcardExclusionDoesNotExcludeViews() {
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        assertThat(replaceViews(query("FROM view1,-view*"), false), matchesPlan(query("FROM emp1")));
        // With the setting on, the exclusion matches view1 and removes it.
        assertThat(replaceViews(query("FROM view1,-view*"), true), matchesPlan(query("FROM -view*")));
    }

    public void testWildcardsMatchViewsFalseDoesNotExpandWildcard() {
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        // wildcard pattern — skipped; relation returned unchanged
        assertThat(replaceViews(query("FROM view*"), false), matchesPlan(query("FROM view*")));
        // exact name — still matched regardless of the setting
        assertThat(replaceViews(query("FROM view1"), false), matchesPlan(query("FROM emp1")));
        // cluster-alias wildcard with concrete index expression — the `*` is a project selector, not an
        // index wildcard, so the pattern is not filtered and reaches the view resolver. In a non-CPS context
        // (this test), no view matches `*:view1` (remote pattern), so the relation is returned unchanged.
        // In CPS mode the resolver would create a REQUIRED shadow for the linked-project lookup.
        assertThat(replaceViews(query("FROM *:view1"), false), matchesPlan(query("FROM *:view1")));
    }

    /**
     * A wildcard matches views one level at a time. The outer query's {@code wildcards_match_views} resolves the first
     * view; that view's own {@code SET} resolves the next; a definition without the {@code SET} stops there, whatever
     * the level above it asked for.
     */
    public void testWildcardsMatchViewsInsideViewDefinitionsResolveOneMoreLevel() {
        addIndex("abc");
        addIndex("bcd");
        addIndex("cde");
        addIndex("c_only");
        addView("c_view", "FROM c_only");
        addView("b_view", "FROM c*");
        addView("a_view", "FROM b*");

        // No SET anywhere: the outer wildcard matches the index pattern only, not a_view.
        assertThat(relationPatterns(replaceViews(query("FROM a*"), false)), equalTo(Set.of("a*")));
        // An exact name still resolves the view, and that view's body still does not match further views.
        assertThat(relationPatterns(replaceViews(query("FROM a_view"), false)), equalTo(Set.of("b*")));

        // The outer SET resolves a_view. a_view did not SET the flag, so b* matches the index pattern and not b_view.
        assertThat(relationPatterns(replaceViews(query("FROM a*"), true)), equalTo(Set.of("a*", "b*")));
        assertWarnings(wildcardsStoppedWarning("a_view", "view [b_view]"));

        // a_view opts in. b* now matches b_view, whose own body (no SET) matches c* and not c_view.
        addView("a_view", "SET wildcards_match_views=true; FROM b*");
        assertThat(relationPatterns(replaceViews(query("FROM a*"), true)), equalTo(Set.of("a*", "b*", "c*")));
        assertWarnings(wildcardsStoppedWarning("a_view", "b_view", "view [c_view]"));
        // The outer SET is what opened a_view. Turning it off hides a_view again, even though a_view itself opted in.
        assertThat(relationPatterns(replaceViews(query("FROM a*"), false)), equalTo(Set.of("a*")));

        // b_view opts in too, so c* matches c_view and contributes c_only. Each definition stands alone.
        addView("b_view", "SET wildcards_match_views=true; FROM c*");
        assertThat(relationPatterns(replaceViews(query("FROM a*"), true)), equalTo(Set.of("a*", "b*", "c*", "c_only")));
    }

    public void testWildcardsStoppedWarningReportsViewCircularOnAnyPathOnlyAsCircular() {
        addIndex("cy_data");
        addView("cy_other", "FROM cy_data");
        addView("s_inner", "FROM cy_*");
        addView("t_outer", "SET wildcards_match_views=true; FROM s_inner");
        addView("cy_u", "FROM t_outer");
        // s_inner is reached both directly through t_outer and through cy_u, which encloses it on the second path.
        replaceViews(query("FROM t_outer, cy_u"), true);
        assertWarnings(
            wildcardsStoppedWarning("t_outer", "s_inner", "view [cy_other]")
                + ", excluding view [cy_u] from its wildcards since matching it would be a circular reference"
        );
    }

    /**
     * A {@code ::data} selector reads a view as its bare name does, while a {@code ::failures} selector reads no view, so a body
     * wildcard with a selector is reported with what normal resolution with the setting would read.
     */
    public void testWildcardsStoppedWarningMatchesWildcardWithSelector() {
        addIndex("sel_data");
        addView("sel_one", "FROM sel_data");
        addView("sel_two", "FROM sel_data");
        addView("data_body", "FROM sel_*::data");
        addView("failures_body", "FROM sel_*::failures");

        replaceViews(query("FROM data_body"), true);
        assertWarnings(wildcardsStoppedWarning("data_body", "views [sel_one], [sel_two]"));
        replaceViews(query("FROM failures_body"), true);
        ensureNoWarnings();
    }

    /** A view named exactly with {@code ::data} is read, so it is not missed; with {@code ::failures} its data is not read. */
    public void testWildcardsStoppedWarningCountsViewNamedWithDataSelectorAsRead() {
        addIndex("sel_data");
        addView("sel_one", "FROM sel_data");
        addView("sel_two", "FROM sel_data");
        addView("named_body", "FROM sel_one::data, sel_*");
        addView("failures_named_body", "FROM sel_one::failures, sel_*");

        replaceViews(query("FROM named_body"), true);
        assertWarnings(wildcardsStoppedWarning("named_body", "view [sel_two]"));
        replaceViews(query("FROM failures_named_body"), true);
        assertWarnings(wildcardsStoppedWarning("failures_named_body", "views [sel_one], [sel_two]"));
    }

    private static String wildcardsStoppedWarning(String viewName, String matched) {
        return wildcardsStoppedWarning(null, viewName, matched);
    }

    private static String wildcardsStoppedWarning(@Nullable String settingView, String viewName, String matched) {
        return "SET wildcards_match_views=true"
            + (settingView == null ? "" : " in view [" + settingView + "]")
            + " does not affect the contents of view ["
            + viewName
            + "], so its wildcards did not match "
            + matched
            + "; use that setting inside the view definition if you wish to change the view behaviour";
    }

    public void testViewDefinitionAllowsOnlyBoundaryScopedSettings() {
        ParsingException rejected = expectThrows(ParsingException.class, () -> parse("SET time_zone=\"UTC\"; FROM idx", "v"));
        assertThat(rejected.getMessage(), containsString("SET [time_zone] is not allowed in views"));
        assertThat(rejected.getMessage(), containsString("unmapped_fields"));

        ParsingException both = expectThrows(
            ParsingException.class,
            () -> parse("SET time_zone=\"UTC\"; SET project_routing=\"_alias:us\"; FROM idx", "v")
        );
        assertThat(both.getMessage(), containsString("SET [project_routing, time_zone] is not allowed in views"));
        assertThat(both.getMessage(), containsString("unmapped_fields"));

        ParsingException loadAll = expectThrows(ParsingException.class, () -> parse("SET unmapped_fields=\"LOAD_ALL\"; FROM idx", "v"));
        assertThat(loadAll.getMessage(), containsString("not supported in views"));
        assertErrorAt(loadAll, 1, 1);

        // The error points at the offending SET statement, also when it is not the first one.
        ParsingException secondSet = expectThrows(
            ParsingException.class,
            () -> parse("SET wildcards_match_views=true; SET unmapped_fields=\"LOAD_ALL\"; FROM idx", "v")
        );
        assertThat(secondSet.getMessage(), containsString("not supported in views"));
        assertErrorAt(secondSet, 1, 33);
        assertErrorAt(rejected, 1, 1);

        // Allowed settings still get the normal value validation.
        ParsingException bogusMode = expectThrows(ParsingException.class, () -> parse("SET unmapped_fields=\"bogus\"; FROM idx", "v"));
        assertThat(bogusMode.getMessage(), containsString("Error validating setting [unmapped_fields]"));
        assertErrorAt(bogusMode, 1, 1);
        ParsingException notBoolean = expectThrows(ParsingException.class, () -> parse("SET wildcards_match_views=\"yes\"; FROM idx", "v"));
        assertThat(notBoolean.getMessage(), containsString("Setting [wildcards_match_views] must be of type"));
        assertErrorAt(notBoolean, 1, 1);

        parse("SET unmapped_fields=\"load\"; FROM idx", "v");
        parse("SET unmapped_fields=\"nullify\"; FROM idx", "v");
        parse("SET wildcards_match_views=true; FROM idx", "v");
        parse("SET wildcards_match_datasets=false; FROM idx", "v");
        parse("FROM idx", "v");
    }

    /**
     * A view definition is validated without query parameters, so it can't contain any, and it is never parsed with the parameters of
     * a caller's request. The reserved value of {@code param_any_value}, which a parameter holds to stand for "Any", relies on that:
     * views have no reserved value, as they have no parameters to apply it to. If views get parameters, decide first what
     * {@code param_any_value} means inside a view, and what it means for a view called with a different value.
     */
    public void testViewDefinitionCannotHaveParameters() {
        Map<String, String> queryToError = Map.of(
            "FROM idx | WHERE a == ?x",
            "Unknown query parameter [x]",
            "FROM idx | KEEP ??x",
            "Unknown query parameter [x]",
            "FROM idx | WHERE a == ?",
            "Not enough actual parameters 0"
        );
        queryToError.forEach((query, error) -> {
            RuntimeException e = expectThrows(RuntimeException.class, () -> addView("v", query));
            assertThat(query, e.getCause(), instanceOf(ParsingException.class));
            assertThat(query, e.getCause().getMessage(), containsString(error));
        });
    }

    public void testMixedViewAndIndexMergedUnresolvedRelation() {
        addView("view1", "FROM emp");
        addIndex("index1");
        LogicalPlan plan = query("FROM view1, index1");
        LogicalPlan rewritten = replaceViews(plan);
        assertThat(rewritten, instanceOf(UnresolvedRelation.class));
        assertThat(as(rewritten, UnresolvedRelation.class).indexPattern().indexPattern(), equalTo("emp,index1"));
    }

    public void testMissingIndexPreservedWhenMixedWithView() {
        addView("view1", "FROM emp");
        LogicalPlan plan = query("FROM view1, missing-index");
        LogicalPlan rewritten = replaceViews(plan);
        assertThat(as(rewritten, UnresolvedRelation.class).indexPattern().indexPattern(), equalTo("emp,missing-index"));
    }

    public void testMissingIndexPreservedWhenMixedWithViewWithPipes() {
        addView("view1", "FROM emp | WHERE emp.age > 30");
        LogicalPlan plan = query("FROM view1, missing-index");
        LogicalPlan rewritten = replaceViews(plan);
        assertThat(rewritten, instanceOf(UnionAll.class));
    }

    public void testReplaceViewsPlanWildcard() {
        addView("view_1", "FROM emp1 | WHERE emp.age > 30");
        addView("view_2", "FROM emp2 | WHERE emp.age < 40");
        addView("view_3", "FROM emp3 | WHERE emp.salary > 50000");
        LogicalPlan plan = query("FROM view*");
        assertThat(replaceViews(plan), matchesPlan(query("""
            FROM
            (FROM emp1 | WHERE emp.age > 30),
            (FROM emp2 | WHERE emp.age < 40),
            (FROM emp3 | WHERE emp.salary > 50000)""")));
    }

    public void testReplaceViewsPlanWildcardAll() {
        addView("view_1", "FROM emp1 | WHERE emp.age > 30");
        addView("view_2", "FROM emp2 | WHERE emp.age < 40");
        addView("view_3", "FROM emp3 | WHERE emp.salary > 50000");
        LogicalPlan plan = query("FROM *");
        // The * wildcard is preserved because concrete indices from setupTest() also match.
        assertThat(replaceViews(plan), matchesPlan(query("""
            FROM
            (FROM *),
            (FROM emp1 | WHERE emp.age > 30),
            (FROM emp2 | WHERE emp.age < 40),
            (FROM emp3 | WHERE emp.salary > 50000)""")));
    }

    public void testReplaceViewsPlanWildcardWithIndex() {
        addIndex("viewX");
        addView("view_1", "FROM emp1 | WHERE emp.age > 30");
        addView("view_2", "FROM emp2 | WHERE emp.age < 40");
        addView("view_3", "FROM emp3 | WHERE emp.salary > 50000");
        LogicalPlan plan = query("FROM view*");
        assertThat(replaceViews(plan), matchesPlan(query("""
            FROM
            (FROM view*),
            (FROM emp1 | WHERE emp.age > 30),
            (FROM emp2 | WHERE emp.age < 40),
            (FROM emp3 | WHERE emp.salary > 50000)""")));
    }

    public void testReplaceViewsPlanWildcardWithIndexAll() {
        addIndex("viewX");
        addView("view_1", "FROM emp1 | WHERE emp.age > 30");
        addView("view_2", "FROM emp2 | WHERE emp.age < 40");
        addView("view_3", "FROM emp3 | WHERE emp.salary > 50000");
        LogicalPlan plan = query("FROM *");
        assertThat(replaceViews(plan), matchesPlan(query("""
            FROM
            (FROM *),
            (FROM emp1 | WHERE emp.age > 30),
            (FROM emp2 | WHERE emp.age < 40),
            (FROM emp3 | WHERE emp.salary > 50000)""")));
    }

    public void testReplaceViewsNestedWildcard() {
        addView("view_1", "FROM emp1");
        addView("view_2", "FROM emp2");
        addView("view_3", "FROM emp3");
        addView("view_1_2", "FROM view_1, view_2");
        addView("view_1_3", "FROM view_1, view_3");
        LogicalPlan plan = query("FROM view_1_*");
        assertThat(replaceViews(plan), matchesPlan(query("FROM (FROM emp1,emp3),(FROM emp1,emp2)")));
    }

    public void testReplaceViewsNestedWildcardNonOverlapping() {
        addView("view_1", "FROM emp1");
        addView("view_2", "FROM emp2");
        addView("view_3", "FROM emp3");
        addView("view_4", "FROM emp4");
        addView("view_x1", "FROM view_1, view_2");
        addView("view_x2", "FROM view_3, view_4");
        LogicalPlan plan = query("FROM view_x*");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp1,emp2,emp3,emp4")));
    }

    public void testReplaceViewsNestedWildcardWithIndex() {
        addIndex("view_1_X");
        addView("view_1", "FROM emp1");
        addView("view_2", "FROM emp2");
        addView("view_3", "FROM emp3");
        addView("view_1_2", "FROM view_1, view_2");
        addView("view_1_3", "FROM view_1, view_3");
        LogicalPlan plan = query("FROM view_1_*");
        assertThat(replaceViews(plan), matchesPlan(query("FROM (FROM emp1,emp3,view_1_*),(FROM emp1,emp2)")));
    }

    public void testReplaceViewsNestedWildcards() {
        addView("view_1", "FROM emp1");
        addView("view_2", "FROM emp2");
        addView("view_3", "FROM emp3");
        addView("view_1_2", "FROM view_1, view_2");
        addView("view_1_3", "FROM view_1, view_3");
        addView("view_2_1", "FROM view_2, view_1");
        addView("view_2_3", "FROM view_2, view_3");
        addView("view_3_1", "FROM view_3, view_1");
        addView("view_3_2", "FROM view_3, view_2");
        LogicalPlan plan = query("FROM view_1_*, view_2_*, view_3_*");
        assertThat(replaceViews(plan), matchesPlan(query("""
            FROM
            (FROM emp1,emp2), (FROM emp1,emp3), (FROM emp2,emp1),
            (FROM emp2,emp3), (FROM emp3,emp1), (FROM emp3,emp2)""")));
    }

    public void testReplaceViewsNestedWildcardsWithIndex() {
        addIndex("view_2_X");
        addView("view_1", "FROM emp1");
        addView("view_2", "FROM emp2");
        addView("view_3", "FROM emp3");
        addView("view_1_2", "FROM view_1, view_2");
        addView("view_1_3", "FROM view_1, view_3");
        addView("view_2_1", "FROM view_2, view_1");
        addView("view_2_3", "FROM view_2, view_3");
        addView("view_3_1", "FROM view_3, view_1");
        addView("view_3_2", "FROM view_3, view_2");
        LogicalPlan plan = query("FROM view_1_*, view_2_*, view_3_*");
        LogicalPlan rewritten = replaceViews(plan);
        assertThat(rewritten, matchesPlan(query("""
            FROM
            (FROM emp1,emp3,view_2_*),
            (FROM emp1,emp2),
            (FROM emp2,emp1),
            (FROM emp2,emp3),
            (FROM emp3,emp1),
            (FROM emp3,emp2)""")));
    }

    public void testReplaceViewsNestedWildcardsWithIndexes() {
        addIndex("view_1_X");
        addIndex("view_2_X");
        addIndex("view_3_X");
        addView("view_1", "FROM emp1");
        addView("view_2", "FROM emp2");
        addView("view_3", "FROM emp3");
        addView("view_1_2", "FROM view_1, view_2");
        addView("view_1_3", "FROM view_1, view_3");
        addView("view_2_1", "FROM view_2, view_1");
        addView("view_2_3", "FROM view_2, view_3");
        addView("view_3_1", "FROM view_3, view_1");
        addView("view_3_2", "FROM view_3, view_2");
        LogicalPlan plan = query("FROM view_1_*, view_2_*, view_3_*");
        LogicalPlan rewritten = replaceViews(plan);
        assertThat(rewritten, matchesPlan(query("""
            FROM
            (FROM emp1,emp3,view_1_*,view_2_*,view_3_*),
            (FROM emp1,emp2),
            (FROM emp2,emp1),
            (FROM emp2,emp3),
            (FROM emp3,emp1),
            (FROM emp3,emp2)""")));
    }

    public void testReplaceViewsNestedPlansWildcard() {
        addView("view_1", "FROM emp1 | WHERE emp.age > 30");
        addView("view_2", "FROM emp2 | WHERE emp.age < 40");
        addView("view_3", "FROM emp3 | WHERE emp.salary > 50000");
        addView("view_1_2", "FROM view_1, view_2");
        addView("view_1_3", "FROM view_1, view_3");
        LogicalPlan plan = query("FROM view_1_*");
        LogicalPlan rewritten = replaceViews(plan);
        // Nested BranchPlans are flattened into the parent, so all branches appear at the top level
        assertThat(rewritten, instanceOf(BranchPlan.class));
        List<LogicalPlan> subqueries = rewritten.children();
        assertThat(subqueries.size(), equalTo(4));
        assertThat(
            subqueries,
            containsInAnyOrder(
                matchesPlan(query("FROM emp1 | WHERE emp.age > 30")),
                matchesPlan(query("FROM emp1 | WHERE emp.age > 30")),
                matchesPlan(query("FROM emp2 | WHERE emp.age < 40")),
                matchesPlan(query("FROM emp3 | WHERE emp.salary > 50000"))
            )
        );
    }

    public void testReplaceViewsNestedPlansWildcardWithIndex() {
        addIndex("view_1_X");
        addView("view_1", "FROM emp1 | WHERE emp.age > 30");
        addView("view_2", "FROM emp2 | WHERE emp.age < 40");
        addView("view_3", "FROM emp3 | WHERE emp.salary > 50000");
        addView("view_1_2", "FROM view_1, view_2");
        addView("view_1_3", "FROM view_1, view_3");
        LogicalPlan plan = query("FROM view_1_*");
        LogicalPlan rewritten = replaceViews(plan);
        // Nested BranchPlans are flattened into the parent, so all branches appear at the top level
        assertThat(rewritten, instanceOf(BranchPlan.class));
        List<LogicalPlan> subqueries = rewritten.children();
        assertThat(subqueries.size(), equalTo(5));
        assertThat(
            subqueries,
            containsInAnyOrder(
                matchesPlan(query("FROM emp1 | WHERE emp.age > 30")),
                matchesPlan(query("FROM emp1 | WHERE emp.age > 30")),
                matchesPlan(query("FROM emp2 | WHERE emp.age < 40")),
                matchesPlan(query("FROM emp3 | WHERE emp.salary > 50000")),
                matchesPlan(query("FROM view_1_*"))
            )
        );
    }

    public void testReplaceViewsNestedPlansWildcards() {
        addView("view_1", "FROM emp1 | WHERE emp.age > 30");
        addView("view_2", "FROM emp2 | WHERE emp.age < 40");
        addView("view_3", "FROM emp3 | WHERE emp.salary > 50000");
        addView("view_4", "FROM emp4 | WHERE emp.salary < 100000");
        addView("view_5", "FROM emp5 | WHERE emp.gender == \"M\"");
        addView("view_6", "FROM emp6 | WHERE emp.gender == \"F\"");
        int leafCount = 6;
        List<String> wildcardPatterns = new ArrayList<>();
        for (int i = 1; i <= leafCount; i++) {
            for (int j = 1; j <= leafCount; j++) {
                if (i != j) {
                    addView("view_" + i + "_" + j, "FROM view_" + i + ", view_" + j);
                }
            }
            wildcardPatterns.add("view_" + i + "_*");
        }
        LogicalPlan plan = query("FROM " + String.join(", ", wildcardPatterns));
        LogicalPlan rewritten = replaceViews(plan);
        // We cannot express the expected plan easily, so we check its structure instead
        assertThat(rewritten, instanceOf(BranchPlan.class));
        List<LogicalPlan> subqueries = rewritten.children();
        assertThat(subqueries.size(), equalTo(leafCount * (leafCount - 1)));
        for (LogicalPlan child : subqueries) {
            child = (child instanceof Subquery subquery) ? subquery.child() : child;
            assertThat(child, instanceOf(BranchPlan.class));
            List<LogicalPlan> subchildren = child.children();
            assertThat(subchildren.size(), equalTo(2));
            assertThat(
                subchildren,
                matchesAnyXOf(
                    2,
                    query("FROM emp1 | WHERE emp.age > 30"),
                    query("FROM emp2 | WHERE emp.age < 40"),
                    query("FROM emp3 | WHERE emp.salary > 50000"),
                    query("FROM emp4 | WHERE emp.salary < 100000"),
                    query("FROM emp5 | WHERE emp.gender == \"M\""),
                    query("FROM emp6 | WHERE emp.gender == \"F\"")
                )
            );
        }
    }

    public void testViewDepthExceeded() {
        addView("view1", "FROM emp");
        addView("view2", "FROM view1");
        addView("view3", "FROM view2");
        addView("view4", "FROM view3");
        addView("view5", "FROM view4");
        addView("view6", "FROM view5");
        addView("view7", "FROM view6");
        addView("view8", "FROM view7");
        addView("view9", "FROM view8");
        addView("view10", "FROM view9");
        addView("view11", "FROM view10");

        // FROM view11 should fail
        {
            Exception e = expectThrows(VerificationException.class, () -> replaceViews(query("FROM view11")));
            assertThat(e.getMessage(), startsWith("The maximum allowed view depth of 10 has been exceeded"));
        }
        // But FROM view10 should work
        {
            LogicalPlan rewritten = replaceViews(query("FROM view10"));
            assertThat(rewritten, matchesPlan(query("FROM emp")));
        }
    }

    public void testIndexViewOriginsRecordImmediateView() {
        addView("v1", "FROM missing | KEEP f1");
        assertThat(viewChains("FROM emp, v1", "missing"), equalTo(Set.of(List.of("v1"))));
    }

    public void testIndexViewOriginsRecordNestedViewChain() {
        addView("outer", "FROM inner | KEEP f1");
        addView("inner", "FROM missing");
        assertThat(viewChains("FROM outer", "missing"), equalTo(Set.of(List.of("outer", "inner"))));
    }

    public void testIndexViewOriginsSurviveMergedPassThroughViews() {
        addView("bare1", "FROM missing1");
        addView("bare2", "FROM missing2");
        IndexViewOrigins origins = indexViewOrigins("FROM bare1, bare2");
        assertThat(origins.chainsByPattern().get("missing1"), equalTo(Set.of(List.of("bare1"))));
        assertThat(origins.chainsByPattern().get("missing2"), equalTo(Set.of(List.of("bare2"))));
    }

    public void testIndexViewOriginsRecordEveryViewReferencingIndex() {
        addView("v1", "FROM missing | KEEP f1");
        addView("v2", "FROM missing | KEEP f2");
        assertThat(viewChains("FROM v1, v2", "missing"), equalTo(Set.of(List.of("v1"), List.of("v2"))));
    }

    public void testIndexViewOriginsRecordViewWhenQueryAlsoNamesIndex() {
        addView("v1", "FROM missing | KEEP f1");
        assertThat(viewChains("FROM missing, v1", "missing"), equalTo(Set.of(List.of("v1"))));
    }

    public void testIndexViewOriginsIgnoreIndicesNamedByQuery() {
        addView("v1", "FROM emp | KEEP f1");
        assertThat(viewChains("FROM missing, v1", "missing"), nullValue());
    }

    private static String pipes(int count) {
        return " | WHERE a > 0".repeat(count);
    }

    private static final String MAX_PLAN_NODES_ERROR =
        "ES|QL query exceeded the maximum of [500] plan nodes allowed after expanding views, subqueries and FORKs.";

    public void testMaxPlanNodesCountWithDeepView() {
        addView("long_view", "FROM emp" + pipes(300));
        String q = "FROM long_view" + pipes(150);
        replaceViews(query(q));
        expectThrows(VerificationException.class, startsWith(MAX_PLAN_NODES_ERROR), () -> replaceViews(query(q + pipes(50))));
    }

    /**
     * The limit only applies to queries that expand views or IN subqueries. A FORK repeats its upstream plan in every branch, so this
     * query has more than the maximum number of nodes, but nothing is expanded.
     */
    public void testMaxPlanNodesCountDoesNotApplyWithoutViewsOrSubqueries() {
        replaceViews(query("FROM emp" + pipes(400) + " | FORK (WHERE a > 0) (WHERE a > 1)"));
    }

    public void testMaxPlanNodesCountWithNestedDeepViews() {
        addView("view_c", "FROM emp" + pipes(100));
        addView("view_b", "FROM view_c" + pipes(100));
        addView("view_a", "FROM view_b" + pipes(100));
        replaceViews(query("FROM view_a" + pipes(150)));
        expectThrows(VerificationException.class, startsWith(MAX_PLAN_NODES_ERROR), () -> replaceViews(query("FROM view_a" + pipes(200))));
    }

    public void testMaxPlanNodesCountWithDeepSubqueriesAndViews() {
        addView("long_view", "FROM emp" + pipes(300));
        replaceViews(query("FROM emp1, (FROM long_view" + pipes(50) + ")" + pipes(100)));
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViews(query("FROM emp1, (FROM long_view" + pipes(50) + ")" + pipes(150)))
        );
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViews(query("FROM emp1, (FROM long_view" + pipes(200) + ")" + pipes(50)))
        );

        addView("inner_view", "FROM emp" + pipes(200));
        addView("outer_view", "FROM emp1, (FROM inner_view" + pipes(100) + ")" + pipes(100));
        replaceViews(query("FROM outer_view" + pipes(50)));
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViews(query("FROM outer_view" + pipes(100)))
        );
    }

    public void testMaxPlanNodesCountWithDeepInSubqueriesAndViews() {
        addView("long_view", "FROM emp" + pipes(300));
        replaceViews(query("FROM emp1 | WHERE x IN (FROM long_view" + pipes(150) + ")"));
        expectThrows(VerificationException.class, () -> replaceViews(query("FROM emp1 | WHERE x IN (FROM long_view" + pipes(200) + ")")));
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViews(query("FROM emp1 | WHERE x IN (FROM long_view" + pipes(100) + ")" + pipes(100)))
        );

        addView("inner_view", "FROM emp" + pipes(150));
        addView("outer_view", "FROM emp1 | WHERE x IN (FROM inner_view" + pipes(100) + ")" + pipes(50));
        replaceViews(query("FROM outer_view" + pipes(150)));
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViews(query("FROM outer_view" + pipes(200)))
        );

        addView("view_1", "FROM emp2" + pipes(200));
        addView("view_2", "FROM emp3" + pipes(250));
        replaceViews(query("FROM emp1 | WHERE x IN (FROM view_1) | WHERE y IN (FROM view_2)"));

        addView("bigger_view_1", "FROM emp2" + pipes(250));
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViews(query("FROM emp1 | WHERE x IN (FROM bigger_view_1) | WHERE y IN (FROM view_2)"))
        );
    }

    public void testMaxPlanNodesCountWithDeepMarkInSubqueries() {
        addView("long_view", "FROM emp" + pipes(300));
        String first = "FROM emp1 | WHERE x IN (FROM long_view %s) OR y IN (FROM emp2)";
        replaceViews(query(Strings.format(first, pipes(100))));
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViews(query(Strings.format(first, pipes(200))))
        );

        String second = "FROM emp1 | WHERE x IN (FROM emp2) OR y IN (FROM long_view %s)";
        replaceViews(query(Strings.format(second, pipes(100))));
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViews(query(Strings.format(second, pipes(200))))
        );
    }

    public void testMaxPlanNodesCountWithDeepInSubqueries() {
        addView("view_with_in_subquery", "FROM emp | WHERE x IN (FROM emp2" + pipes(300) + ")");
        replaceViews(query("FROM view_with_in_subquery" + pipes(150)));
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViews(query("FROM view_with_in_subquery" + pipes(200)))
        );
    }

    /**
     * The nodes of sibling views are all added up
     */
    public void testMaxPlanNodesCountWithSiblingViews() {
        addView("view_a", "FROM emp" + pipes(100));
        addView("view_b", "FROM emp" + pipes(100));
        addView("view_c", "FROM emp" + pipes(100));
        replaceViews(query("FROM view_a, view_b" + pipes(150)));
        replaceViews(query("FROM view_a, (FROM view_b), (FROM view_c" + pipes(75) + ")" + pipes(75)));
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViews(query("FROM view_a, view_b" + pipes(300)))
        );
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViews(query("FROM view_a, (FROM view_b), (FROM view_c" + pipes(100) + ")" + pipes(100)))
        );
    }

    public void testMaxPlanNodesCountWithViewAndFork() {
        addView("long_view", "FROM emp" + pipes(100));
        // Fork duplicates the full query for both branches so we need to be careful to count after that duplication
        String fork = " | FORK (WHERE a > 0 | WHERE a > 1 | WHERE a > 2) (WHERE a > 3)";
        replaceViews(query("FROM long_view" + pipes(100) + fork));
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViews(query("FROM long_view" + pipes(150) + fork))
        );
    }

    /**
     * Each view FORKs over the previous one, so the expanded plan doubles at every level and goes over the plan size limit well
     * before the view depth limit. The view-side twin of {@code LetResolverTests#testBigForkExpansionRejected}.
     */
    public void testMaxPlanNodesCountWithChainedForkViews() {
        addView("fork_view_0", "FROM emp | FORK (WHERE a > 0) (WHERE a < 0)");
        for (int i = 1; i < 9; i++) {
            addView("fork_view_" + i, "FROM fork_view_" + (i - 1) + " | FORK (WHERE a > 0) (WHERE a < 0)");
        }
        replaceViews(query("FROM fork_view_3"));
        expectThrows(VerificationException.class, startsWith(MAX_PLAN_NODES_ERROR), () -> replaceViews(query("FROM fork_view_8")));
    }

    public void testMaxQueryDepthOfViewWithoutRelation() {
        addView("row_view", "ROW a = 1" + pipes(300));
        addView("outer_view", "FROM row_view" + pipes(150));
        addView("too_long_outer_view", "FROM row_view" + pipes(200));
        replaceViews(query("FROM outer_view"));
        expectThrows(VerificationException.class, startsWith(MAX_PLAN_NODES_ERROR), () -> replaceViews(query("FROM too_long_outer_view")));
    }

    public void testMaxPlanNodesCountWithExponentialViewsAndSubqueries() {
        int maxDepth = 50;
        for (int k = 1; k <= maxDepth; k++) {
            addView("growing_view_" + k, "FROM emp" + pipes(k));
        }
        // about 5,000 nodes, four for each pipe: the command, the comparison, and its two operands
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViews(query(inSubqueriesOfGrowingViews(maxDepth)))
        );
    }

    public void testMaxPlanNodesCountDoesNotApplyWithoutViews() {
        // far over MAX_COMMAND_COUNT in expression nodes, but no view is involved so nothing is checked
        replaceViews(query("FROM emp | EVAL y = COALESCE(" + String.join(", ", Collections.nCopies(20_000, "a")) + ")"));
    }

    private static String inSubqueriesOfGrowingViews(int count) {
        StringBuilder query = new StringBuilder("FROM emp1");
        for (int k = 1; k <= count; k++) {
            query.append(" | WHERE x IN (FROM growing_view_").append(k).append(")");
        }
        return query.toString();
    }

    public void testMaxPlanNodesIsConfigurable() {
        addView("long_view", "FROM emp" + pipes(10));
        // 5 pipes in the query plus 10 in the view
        replaceViewsWithMaxPlanNodesCount(query("FROM long_view" + pipes(5)), 20);
        expectThrows(
            VerificationException.class,
            startsWith("ES|QL query exceeded the maximum of [15] plan nodes allowed after expanding views, subqueries and FORKs"),
            () -> replaceViewsWithMaxPlanNodesCount(query("FROM long_view" + pipes(5)), 15)
        );
    }

    /**
     * The parser does not count the commands of a bare {@code (FROM emp2)} subquery, so the plan node limit is the only bound on how
     * many IN subqueries one command can hold. Each rewrite adds at least two nodes, so these cross the limit within a single
     * EVAL and must be rejected.
     */
    public void testMaxPlanNodesCountWithWideInSubqueries() {
        addView("some_view", "FROM emp");
        int count = 30_000;
        int maxPlanNodesCount = 500;

        StringBuilder eval = new StringBuilder("FROM emp1 | EVAL ");
        for (int i = 0; i < count; i++) {
            eval.append(i == 0 ? "" : ", ").append("a").append(i).append(" = x IN (FROM emp2)");
        }
        var e = expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViewsWithMaxPlanNodesCount(query(eval.toString()), maxPlanNodesCount)
        );
        assertExpansionStaysCloseToMaxNodes(e, maxPlanNodesCount);
    }

    public void testMaxPlanNodesCountWithWideInSubqueriesInFilter() {
        addView("some_view", "FROM emp");
        int count = 280;
        int maxPlanNodesCount = 500;

        String filter = "FROM emp1 | WHERE " + String.join(" AND ", Collections.nCopies(count, "x IN (FROM emp2)"));
        var e = expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViewsWithMaxPlanNodesCount(query(filter), maxPlanNodesCount)
        );
        assertExpansionStaysCloseToMaxNodes(e, maxPlanNodesCount);
    }

    public void testMaxPlanNodesCountWithWideInSubqueriesInStats() {
        addView("some_view", "FROM emp");
        int count = 10_000;
        int maxPlanNodesCount = 500;

        StringBuilder stats = new StringBuilder("FROM emp1 | STATS ");
        for (int i = 0; i < count; i++) {
            stats.append(i == 0 ? "" : ", ").append("c").append(i).append(" = COUNT(*) WHERE x IN (FROM emp2)");
        }
        var e = expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> replaceViewsWithMaxPlanNodesCount(query(stats.toString()), maxPlanNodesCount)
        );
        assertExpansionStaysCloseToMaxNodes(e, maxPlanNodesCount);
    }

    // To check when expanding the views / subqueries we do not go massively over the max number of allowed planning nodes
    private static void assertExpansionStaysCloseToMaxNodes(VerificationException e, int maxPlanNodesCount) {
        var foundNodesPattern = Pattern.compile("Found at least \\[(\\d+)\\] plan nodes").matcher(e.getMessage());
        assertTrue(e.getMessage(), foundNodesPattern.find());
        var numExpandedNodes = Integer.parseInt(foundNodesPattern.group(1));
        // We check when expanding the query inside InSubqueryResolver we don't blow up the planning tree exponentially
        // The bound <= 2 * MaxPlanNodesCount is quite generous so the tests using this are not frail.
        assertThat(numExpandedNodes, lessThanOrEqualTo(2 * maxPlanNodesCount));
    }

    public void testCircularViewSelfReference() {
        addView("view_a", "FROM view_a");
        Exception e = expectThrows(VerificationException.class, () -> replaceViews(query("FROM view_a")));
        assertThat(e.getMessage(), containsString("circular view reference 'view_a'"));
    }

    public void testCircularViewMutualReference() {
        addView("view_a", "FROM view_b");
        addView("view_b", "FROM view_a");
        Exception e = expectThrows(VerificationException.class, () -> replaceViews(query("FROM view_a")));
        assertThat(e.getMessage(), containsString("circular view reference 'view_a'"));
        assertThat(e.getMessage(), containsString("view_a -> view_b"));
    }

    public void testCircularViewChain() {
        addView("chain_a", "FROM chain_b");
        addView("chain_b", "FROM chain_c");
        addView("chain_c", "FROM chain_a");
        Exception e = expectThrows(VerificationException.class, () -> replaceViews(query("FROM chain_a")));
        assertThat(e.getMessage(), containsString("circular view reference 'chain_a'"));
        assertThat(e.getMessage(), containsString("chain_a -> chain_b -> chain_c"));
    }

    public void testCircularViewViaWildcard() {
        // A wildcard inside a view body never matches views (SETTINGS_SCOPED_AT_VIEW_BOUNDARIES): the caller's
        // wildcards_match_views must not change which sources a stored definition resolves to. The body's v_*
        // therefore cannot match v_1 itself, so no circular reference can arise through it; the pass-through body
        // collapses into the caller's own identical kept wildcard.
        addView("v_1", "FROM v_*");
        assertThat(replaceViews(query("FROM v_*")), matchesPlan(query("FROM v_*")));
    }

    public void testCircularViewViaWildcardWithIndex() {
        addIndex("v_idx");
        addView("v_1", "FROM v_*");
        // Same as testCircularViewViaWildcard: the body wildcard matches indices only, so no circularity.
        assertThat(replaceViews(query("FROM v_*")), matchesPlan(query("FROM v_*,(FROM v_*)")));
    }

    public void testNonCircularViewInMultiSource() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        addView("view_a", "FROM emp");
        addView("view_b", "FROM view_c");
        addView("view_c", "FROM view_a");
        // view_b -> view_c -> view_a -> emp is a valid chain, not circular.
        // view_a appearing as both a direct source and a transitive dependency of view_b is fine.
        // Both resolve to UnresolvedRelation("emp") but are kept as separate branches (not merged into "emp,emp")
        // because IndexResolution would deduplicate a single "emp,emp" relation, losing the duplicate.
        assertThat(replaceViews(query("FROM view_a, view_b")), matchesPlan(query("FROM (FROM emp),(FROM emp)")));
    }

    public void testCircularViewWithPipes() {
        addView("view_a", "FROM view_b | WHERE emp.age > 30");
        addView("view_b", "FROM view_a | WHERE emp.salary > 50000");
        Exception e = expectThrows(VerificationException.class, () -> replaceViews(query("FROM view_a")));
        assertThat(e.getMessage(), containsString("circular view reference 'view_a'"));
        assertThat(e.getMessage(), containsString("view_a -> view_b"));
    }

    /**
     * https://github.com/elastic/elasticsearch/issues/153030
     * <p>
     * TS command already rejects explicit parenthesized subqueries at parse time (a view is
     * effectively a stored subquery), but a view reference can't be told apart from a plain index
     * pattern until it's resolved. Mixing a view into a TS source used to silently reach the
     * optimizer and fail there with a confusing "optimized incorrectly due to missing references"
     * IllegalStateException, since a view's output can never satisfy the time-series semantics
     * (_tsid, bucketing, etc.) that TS assumes hold across the whole relation.
     */
    public void testViewNotSupportedAsSoleTsSource() {
        assumeTrue("Requires fix for mixing TS with non-TS sources", EsqlCapabilities.Cap.FIX_TS_MIXED_WITH_NON_TS_SOURCES.isEnabled());
        addView("view_a", "FROM emp");
        Exception e = expectThrows(VerificationException.class, () -> replaceViews(query("TS view_a")));
        assertThat(e.getMessage(), containsString("Views are not supported in TS command"));
        assertThat(e.getMessage(), containsString("view_a"));
    }

    public void testViewNotSupportedMixedWithIndexInTsCommand() {
        assumeTrue("Requires fix for mixing TS with non-TS sources", EsqlCapabilities.Cap.FIX_TS_MIXED_WITH_NON_TS_SOURCES.isEnabled());
        addView("view_a", "FROM emp");
        Exception e = expectThrows(VerificationException.class, () -> replaceViews(query("TS emp,view_a")));
        assertThat(e.getMessage(), containsString("Views are not supported in TS command"));
        assertThat(e.getMessage(), containsString("view_a"));
    }

    /**
     * The rejection doesn't care whether the referenced view is itself TS-based internally — a
     * TS-bodied view is just as much a "stored subquery" as a FROM-bodied one, and mixing its
     * output back into an outer TS relation is exactly the shape that used to reach the optimizer
     * and crash. See https://github.com/elastic/elasticsearch/issues/153030.
     */
    public void testTsBasedViewNotSupportedAsSoleTsSource() {
        assumeTrue("Requires fix for mixing TS with non-TS sources", EsqlCapabilities.Cap.FIX_TS_MIXED_WITH_NON_TS_SOURCES.isEnabled());
        addView("ts_view", "TS emp | STATS count(*)");
        Exception e = expectThrows(VerificationException.class, () -> replaceViews(query("TS ts_view")));
        assertThat(e.getMessage(), containsString("Views are not supported in TS command"));
        assertThat(e.getMessage(), containsString("ts_view"));
    }

    public void testTsBasedViewNotSupportedMixedWithIndexInTsCommand() {
        assumeTrue("Requires fix for mixing TS with non-TS sources", EsqlCapabilities.Cap.FIX_TS_MIXED_WITH_NON_TS_SOURCES.isEnabled());
        addView("ts_view", "TS emp | STATS count(*)");
        Exception e = expectThrows(VerificationException.class, () -> replaceViews(query("TS emp,ts_view")));
        assertThat(e.getMessage(), containsString("Views are not supported in TS command"));
        assertThat(e.getMessage(), containsString("ts_view"));
    }

    // Regression test for https://github.com/elastic/elasticsearch/issues/145445:
    // a PROMQL command over an index pattern that mixes a TS source (k8s) with a
    // non-TS view (country_addresses) used to reach the optimizer and fail with
    // "optimized incorrectly due to missing references [_tsid, _timeseries]".
    //
    // The analyzed plan must contain a TimeSeriesAggregate (PROMQL always needs one
    // for the TS branch) and resolve both the k8s EsRelation (TIME_SERIES) and the
    // sample_data EsRelation (STANDARD) from the expanded view body.
    public void testTsBasedViewNotSupportedMixedWithIndexInTsCommandPromql() {
        assumeTrue("Requires fix for mixing TS with non-TS sources", EsqlCapabilities.Cap.FIX_TS_MIXED_WITH_NON_TS_SOURCES.isEnabled());
        addView("ts_view", "TS emp | STATS count(*)");
        Exception e = expectThrows(
            VerificationException.class,
            () -> replaceViews(query("PROMQL index=emp,ts_view step=1d bytes=(last_over_time(event[1d]))"))
        );
        assertThat(e.getMessage(), containsString("Views are not supported in TS command"));
        assertThat(e.getMessage(), containsString("ts_view"));
    }

    /**
     * A view may be *created* with a TS-referencing-a-view body — {@code ViewService.validatePutView}
     * only parses the query, it never resolves it — but *using* that view anywhere must still fail
     * clearly. Before the fix this nested shape didn't crash: it silently discarded the inner TS's
     * time-series semantics and resolved as a plain {@code FROM emp}, since a TS pattern that
     * resolves entirely to a single view branch just returns that branch's own (non-TS) plan.
     * Verified by temporarily reverting the fix and observing {@code replaceViews} return a bare
     * {@code UnresolvedRelation("emp")} with no error. See
     * https://github.com/elastic/elasticsearch/issues/153030.
     */
    public void testViewBodyUsingTsToReferenceAnotherViewIsRejected() {
        assumeTrue("Requires fix for mixing TS with non-TS sources", EsqlCapabilities.Cap.FIX_TS_MIXED_WITH_NON_TS_SOURCES.isEnabled());
        addView("inner_view", "FROM emp");
        addView("outer_view", "TS inner_view | STATS max(emp_no)");
        expectThrows(
            VerificationException.class,
            allOf(containsString("Views are not supported in TS command"), containsString("inner_view")),
            () -> replaceViews(query("FROM outer_view"))
        );
    }

    /**
     * Confirms the fix's boundary: the opposite direction (FROM referencing a TS-bodied view) is
     * unaffected — the view's own TS aggregation is fully resolved within its body, so nothing
     * about the outer FROM ever needs TS-only semantics. Covered extensively at the REST/csv-spec
     * level too (views.csv-spec "tsView*" family); this is a fast unit-level confirmation living
     * next to the rejection tests above.
     */
    public void testViewWithTsBodyReferencedViaFromStillWorks() {
        addView("ts_view", "TS emp | STATS count(*)");
        LogicalPlan rewritten = replaceViews(query("FROM ts_view"));
        assertThat(rewritten, matchesPlan(query("TS emp | STATS count(*)")));
    }

    public void testViewNextToIndexInEqlTargetIsRejected() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        addView("view_a", "FROM emp");
        addView("view_b", "FROM emp");
        expectThrows(
            VerificationException.class,
            containsString("line 1:1: Views are not supported in EQL command, found view(s) [view_b]; use FROM view_b instead"),
            () -> replaceViews(query("EQL emp,view_b,-view_a \"process where true\""))
        );
    }

    /**
     * The lookup a source function's returned pattern is checked through reads a name as view resolution does: a {@code ::data}
     * selector reads the view itself, so it names the view, and the answer maps the pattern as written to the view it names.
     */
    public void testViewsNamedInReadsADataSelectorAsTheView() {
        addView("v", "FROM emp");
        assertThat(viewsNamedIn("emp", "v::data"), equalTo(Map.of("v::data", "v")));
    }

    /** A {@code ::failures} selector reads no view, and an exclusion names none. */
    public void testViewsNamedInSkipsFailureSelectorsAndExclusions() {
        addView("v", "FROM emp");
        assertThat(viewsNamedIn("v::failures"), equalTo(Map.of()));
        assertThat(viewsNamedIn("emp", "-v"), equalTo(Map.of()));
    }

    /** Date math is evaluated before matching, so a view named through it counts as named. */
    public void testViewsNamedInResolvesDateMath() {
        var date = LocalDate.ofInstant(Instant.now(), ZoneOffset.UTC);
        var resolvedName = DateTimeFormatter.ofPattern("'view-'yyyy.MM.dd", Locale.ROOT).format(date);
        addView(resolvedName, "FROM emp");
        try {
            assertThat(viewsNamedIn("<view-{now/d{yyyy.MM.dd}}>"), equalTo(Map.of("<view-{now/d{yyyy.MM.dd}}>", resolvedName)));
        } catch (AssertionError e) {
            assumeTrue("Date must stay the same during the test", Objects.equals(date, LocalDate.ofInstant(Instant.now(), ZoneOffset.UTC)));
            throw e;
        }
    }

    /** A wildcard is left out: whether one matches views is the query's choice, not the caller's. */
    public void testViewsNamedInLeavesWildcardsOut() {
        addView("v", "FROM emp");
        assertThat(viewsNamedIn("v*"), equalTo(Map.of()));
        assertThat(viewsNamedIn("emp"), equalTo(Map.of()));
    }

    public void testViewAsEqlTargetInViewBodyIsRejected() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        addView("inner_view", "FROM emp");
        addView("outer_view", "EQL inner_view \"process where true\"");
        expectThrows(
            VerificationException.class,
            containsString(
                "line 1:1 (in view [outer_view]): Views are not supported in EQL command, found view(s) [inner_view]; "
                    + "use FROM inner_view instead"
            ),
            () -> replaceViews(query("FROM outer_view"))
        );
    }

    public void testViewAsEqlTargetInSubqueryIsRejected() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        addView("view_a", "FROM emp");
        expectThrows(
            VerificationException.class,
            containsString("line 1:12: Views are not supported in EQL command, found view(s) [view_a]; use FROM view_a instead"),
            () -> replaceViews(query("FROM emp, (EQL view_a \"process where true\")"))
        );
    }

    public void testViewRepeatedInEqlTargetIsReportedOnce() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        addView("view_a", "FROM emp");
        expectThrows(
            VerificationException.class,
            containsString("Views are not supported in EQL command, found view(s) [view_a]; use FROM view_a instead"),
            () -> replaceViews(query("EQL view_a,view_a \"process where true\""))
        );
    }

    public void testEveryViewInEqlTargetIsReported() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        addView("view_a", "FROM emp");
        addView("view_b", "FROM emp");
        expectThrows(
            VerificationException.class,
            containsString("found view(s) [view_a, view_b]; use FROM view_a, view_b instead"),
            () -> replaceViews(query("EQL view_a,emp,view_b \"process where true\""))
        );
    }

    public void testEqlTargetMatchingAViewOnlyThroughAWildcardIsLeftAlone() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        addView("view_a", "FROM emp");
        assertThat(eqlTarget(replaceViews(query("EQL view_* \"process where true\""), true)), equalTo("view_*"));
    }

    public void testViewExcludedFromEqlTargetIsLeftAlone() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        addView("view_a", "FROM emp");
        for (String pattern : List.of("emp,-view_a", "emp,view_a,-view_a", "emp,view_a,-view_*")) {
            assertThat(eqlTarget(replaceViews(query("EQL " + pattern + " \"any where true\""))), equalTo(pattern));
        }
    }

    public void testRemoteEqlTargetIsNotLookedUpOutsideCrossProjectMode() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        addView("view_a", "FROM emp");
        for (String pattern : List.of("remote:view_a", "*:view_a", "remote:view_a,remote:-view_a")) {
            InMemoryViewResolver resolver = viewService.getViewResolver();
            assertThat(eqlTarget(replaceViews(query("EQL " + pattern + " \"process where true\""), resolver)), equalTo(pattern));
            assertThat(pattern, resolver.requestedIndices(), empty());
        }
    }

    public void testRemoteNameNextToAViewInEqlTargetIsNotLookedUp() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        addView("view_a", "FROM emp");
        InMemoryViewResolver resolver = viewService.getViewResolver();
        expectThrows(
            VerificationException.class,
            containsString("found view(s) [view_a]; use FROM view_a instead"),
            () -> replaceViews(query("EQL remote:logs,view_a \"process where true\""), resolver)
        );
        assertThat(resolver.requestedIndices(), contains(List.of("view_a")));
    }

    public void testRemoteEqlTargetIsLookedUpInCrossProjectMode() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        addView("view_a", "FROM emp");
        InMemoryViewResolver resolver = cpsViewResolver();
        assertThat(eqlTarget(replaceViews(query("EQL remote:view_a \"process where true\""), resolver)), equalTo("remote:view_a"));
        assertThat(resolver.requestedIndices(), contains(List.of("remote:view_a")));
    }

    private static String eqlTarget(LogicalPlan plan) {
        return as(plan, UnresolvedEqlRelation.class).indexPattern().indexPattern();
    }

    /**
     * The PromQL sub-parser tags its {@link Source}s with the view name like the ES|QL parser does, so a data node reads
     * their text from the view's query rather than the caller's, which can be shorter than the source position.
     */
    public void testPromqlViewSourcesCarryTheViewName() {
        EsqlStatement statement = parse("PROMQL index=emp step=5m bytes=(sum(rate(network.bytes_in[5m])))", "promql_view");
        PromqlCommand promql = (PromqlCommand) statement.plan().collect(PromqlCommand.class::isInstance).getFirst();
        List<Source> sources = new ArrayList<>();
        promql.promqlPlan().forEachDown(p -> {
            sources.add(p.source());
            p.forEachExpressionDown(Expression.class, e -> sources.add(e.source()));
        });
        List<Source> tagged = sources.stream().filter(s -> s != Source.EMPTY).toList();
        assertThat(tagged, not(empty()));
        for (Source source : tagged) {
            assertThat(source.toString(), source.viewName(), equalTo("promql_view"));
        }
    }

    /**
     * PromQL treats a missing label or metric as absent, so a PROMQL body nullifies in the view's own scope unless the
     * definition sets {@code unmapped_fields} itself. Other bodies keep the default.
     */
    public void testPromqlViewBodyResolvesUnmappedFieldsWithNullify() {
        assertThat(viewSettings("PROMQL index=emp step=5m sum(network.bytes_in)").unmappedFields(), equalTo(UnmappedResolution.NULLIFY));
        assertThat(viewSettings("FROM emp").unmappedFields(), equalTo(UnmappedResolution.DEFAULT));
        assertThat(viewSettings("TS emp | STATS count(*)").unmappedFields(), equalTo(UnmappedResolution.DEFAULT));
        assertThat(
            viewSettings("SET unmapped_fields=\"load\"; PROMQL index=emp step=5m sum(network.bytes_in)").unmappedFields(),
            equalTo(UnmappedResolution.LOAD)
        );
        // DEFAULT asks for the query type's own behavior, which for PromQL is to nullify.
        assertThat(
            viewSettings("SET unmapped_fields=\"default\"; PROMQL index=emp step=5m sum(network.bytes_in)").unmappedFields(),
            equalTo(UnmappedResolution.NULLIFY)
        );
        // The setting stays implicit: only an explicit SET counts as supplied by the view author.
        assertThat(viewSettings("PROMQL index=emp step=5m sum(network.bytes_in)").supplied(), empty());
    }

    /**
     * A cluster default for {@code unmapped_fields} is not the view's own {@code SET}, so a PROMQL body still nullifies under it,
     * as the same PROMQL run directly does. Other bodies take the cluster default.
     */
    public void testPromqlViewBodyNullifiesWhateverTheClusterDefault() {
        for (UnmappedResolution clusterDefault : List.of(UnmappedResolution.LOAD, UnmappedResolution.DEFAULT)) {
            Settings cluster = Settings.builder()
                .put(QuerySettings.UNMAPPED_FIELDS.clusterSetting().getKey(), clusterDefault.settingValue())
                .build();
            assertThat(
                ViewQuerySettings.from(parse("PROMQL index=emp step=5m sum(network.bytes_in)", "v"), cluster, Settings.EMPTY)
                    .unmappedFields(),
                equalTo(UnmappedResolution.NULLIFY)
            );
            assertThat(ViewQuerySettings.from(parse("FROM emp", "v"), cluster, Settings.EMPTY).unmappedFields(), equalTo(clusterDefault));
        }
    }

    private ViewQuerySettings viewSettings(String viewQuery) {
        return ViewQuerySettings.from(parse(viewQuery, "v"), Settings.EMPTY, Settings.EMPTY);
    }

    public void testCircularViewInFork() {
        addView("view_a", "FROM view_b");
        addView("view_b", "FROM view_a");
        Exception e = expectThrows(
            VerificationException.class,
            () -> replaceViews(query("FROM view_a | FORK (WHERE emp.age > 30) (WHERE emp.age < 50)"))
        );
        assertThat(e.getMessage(), containsString("circular view reference 'view_a'"));
    }

    /**
     * Views matched only via wildcards are silently skipped in TS commands — the relation is
     * returned unchanged so field-caps' {@code _index_mode:time_series} filter excludes them
     * naturally. Concrete view names in TS patterns are still rejected (see
     * {@link #testViewNotSupportedAsSoleTsSource} and friends).
     */
    public void testTsWildcardSkipsViews() {
        assumeTrue("Requires TS wildcard skipping views", EsqlCapabilities.Cap.TS_COMMAND_WILDCARDS_SKIP_VIEWS.isEnabled());
        addView("view_a", "FROM emp");
        assertThat(replaceViews(query("TS *")), matchesPlan(query("TS *")));
    }

    /**
     * Exclusion wildcards (e.g. {@code -.*}) in a TS pattern are not concrete view names, so they
     * must not trigger a rejection either. The plan is returned unchanged; field-caps handles the
     * exclusion on real indices.
     */
    public void testTsWildcardWithExclusionSkipsViews() {
        assumeTrue("Requires TS wildcard skipping views", EsqlCapabilities.Cap.TS_COMMAND_WILDCARDS_SKIP_VIEWS.isEnabled());
        addView("view_a", "FROM emp");
        assertThat(replaceViews(query("TS *,-.*")), matchesPlan(query("TS *,-.*")));
    }

    /**
     * Reproduces https://github.com/elastic/elasticsearch/issues/146665
     * FORK queries that reference no views should succeed even when circular views exist on the cluster.
     */
    public void testForkWithCircularViewsOnClusterButNotReferenced() {
        assumeTrue("Requires FORK support", EsqlCapabilities.Cap.FORK_V9.isEnabled());
        addView("view_x", "FROM view_y");
        addView("view_y", "FROM view_x");
        addIndex("logs-001");
        // FORK query with wildcard that matches only the index, not the circular views
        LogicalPlan plan = query("FROM logs-* | FORK (STATS c = COUNT(*)) (LIMIT 5)");
        LogicalPlan result = replaceViews(plan);
        assertNotNull("FORK query should resolve without circular view errors", result);
        assertThat("Plan did not change, no views matched", result, matchesPlan(plan));
    }

    /**
     * Reproduces https://github.com/elastic/elasticsearch/issues/146665
     * FORK query with FROM * but excluding the circular views should succeed.
     */
    public void testForkWithStarWildcardExcludingCircularViews() {
        assumeTrue("Requires FORK support", EsqlCapabilities.Cap.FORK_V9.isEnabled());
        addView("view_x", "FROM view_y");
        addView("view_y", "FROM view_x");
        addIndex("logs");
        // FROM *,-view_* excludes the circular views — should succeed
        LogicalPlan plan = query("FROM *,-view_* | FORK (STATS c = COUNT(*)) (LIMIT 5)");
        LogicalPlan result = replaceViews(plan);
        assertNotNull("FORK query excluding circular views should resolve without errors", result);
        assertThat("Plan did not change, no views matched", result, matchesPlan(plan));
    }

    /**
     * Reproduces <a href="https://github.com/elastic/elasticsearch/issues/146208">#146208</a>.
     * FROM *,-employees* against a cluster populated with the csv-spec views (several simple
     * views whose bodies share underlying wildcard patterns, plus employee views that are
     * excluded by the outer pattern) should not trigger a false circular view reference.
     * <p>
     * This mirrors the manual-server reproduction: the bug only fires when a recursive
     * re-visit of an already-resolved UnresolvedRelation issues a view-resolve request with
     * empty indices, which the security layer expands to "_all". The fix short-circuits that
     * re-entry in {@link ViewResolver#replaceViewsUnresolvedRelation} when all patterns have
     * already been consumed by seenWildcards.
     */
    public void testFromStarExcludingEmployeesWithCsvSpecViews_Issue146208() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        // Indices referenced by the csv-spec view bodies (plus "logs" from default setup)
        addIndex("addresses");
        addIndex("airports");
        addIndex("airports_mp");
        addIndex("languages_lookup_non_unique_key");
        addIndex("employees");

        // Non-employee views from views.csv-spec — none reference each other, but their bodies
        // share underlying index patterns (airports, addresses) that the outer FROM * expands to.
        addView("country_addresses", "FROM addresses | STATS count=COUNT() BY country");
        addView("country_languages", "FROM languages_lookup_non_unique_key | STATS count=COUNT() BY country");
        addView("airports_mp_filtered", "FROM airports | LOOKUP JOIN airports_mp ON abbrev == abbrev");
        addView("country_airports", "FROM airports | STATS count=COUNT() BY country");

        // Employee views — all excluded by the outer -employees* pattern
        addView("employees_all", "FROM employees");
        addView("employees_extra", "FROM employees, employees_all");
        addView("employees_rehired", "FROM employees | WHERE is_rehired == true");
        addView("employees_not_rehired", "FROM employees | WHERE is_rehired == false");

        // Must not throw a circular view reference error.
        LogicalPlan result = replaceViews(query("FROM *,-employees* | LIMIT 1"));
        assertNotNull("FROM *,-employees* should resolve without false circular reference errors", result);
        assertThat("Should match four views and one index pattern", result, matchesPlan(query("""
            FROM *,-employees*,
            (FROM addresses | STATS count=COUNT() BY country),
            (FROM languages_lookup_non_unique_key | STATS count=COUNT() BY country),
            (FROM airports | LOOKUP JOIN airports_mp ON abbrev == abbrev),
            (FROM airports | STATS count=COUNT() BY country)
            | LIMIT 1""")));
    }

    public void testCircularViewExcludedByWildcard() {
        addView("v_1", "FROM v_*");
        LogicalPlan plan = query("FROM v_*,-v_1");
        assertThat(replaceViews(plan), matchesPlan(query("FROM v_*")));
    }

    public void testCircularViewExcludedByConcreteExclusion() {
        addView("view_a", "FROM view_b");
        addView("view_b", "FROM view_a");
        Exception e = expectThrows(VerificationException.class, () -> replaceViews(query("FROM view_a,-view_b")));
        assertThat(e.getMessage(), containsString("circular view reference 'view_a'"));
    }

    public void testCircularViewBodyWithSelfExclusion() {
        addView("v_1", "FROM v_*,-v_1");
        LogicalPlan plan = query("FROM v_1");
        assertThat(replaceViews(plan), matchesPlan(query("FROM v_*")));
    }

    public void testCircularViewBodyWithSelfExclusionAndIndex() {
        addIndex("v_idx");
        addView("v_1", "FROM v_*,-v_1");
        LogicalPlan plan = query("FROM v_1");
        assertThat(replaceViews(plan), matchesPlan(query("FROM v_*")));
    }

    public void testCircularViewBodyWithSelfExclusionAndOtherView() {
        addView("v_1", "FROM v_*,-v_1");
        addView("v_2", "FROM emp");
        LogicalPlan plan = query("FROM v_1");
        // The body wildcard no longer matches the sibling view v_2 (SETTINGS_SCOPED_AT_VIEW_BOUNDARIES), so v_1
        // resolves to the index pattern as written — same as the sibling self-exclusion tests above.
        assertThat(replaceViews(plan), matchesPlan(query("FROM v_*")));
        assertWarnings(wildcardsStoppedWarning("v_1", "view [v_2]"));
    }

    public void testWildcardNonCircularReferenceFromViewSibling() {
        addIndex("idx_otel");
        addIndex("idx_otel_linux");
        addView("wired_otel", "FROM idx_otel, wired_otel_linux");
        addView("wired_otel_linux", "FROM idx_otel_linux");
        addView("wired_otel_query", "FROM wired_otel");

        LogicalPlan plan = query("FROM wired_otel_*");
        assertThat(replaceViews(plan), matchesPlan(query("FROM (FROM idx_otel_linux),(FROM idx_otel,idx_otel_linux)")));
    }

    /**
     * Reproduces the bug where composing two views that share an underlying index pattern
     * inside a parent view incorrectly triggers a "circular view reference" error.
     * The error_triage view uses inline subqueries (FROM (subquery), ...) and one of those
     * subqueries references svc-auth-* which is also the target of the suspicious_ips view.
     * Neither view references the other, so there is no circular reference.
     */
    public void testFalseCircularReferenceWithSharedWildcardInSubqueries() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        // Set up concrete indices matching the wildcard patterns
        addIndex("svc-gateway-logs");
        addIndex("svc-payments-logs");
        addIndex("svc-auth-logs");

        // error_triage uses inline subqueries, one of which references svc-auth-*
        addView(
            "error_triage",
            "FROM (FROM svc-gateway-* | WHERE http_status >= 500 | KEEP @timestamp, http_status),"
                + "(FROM svc-payments-* | WHERE http_status >= 500 | KEEP @timestamp, http_status),"
                + "(FROM svc-auth-* | WHERE http_status >= 500 | KEEP @timestamp, http_status)"
        );

        // suspicious_ips also references svc-auth-* but is a completely separate view
        addView("suspicious_ips", "FROM svc-auth-* | STATS attempts = COUNT(*) BY source_ip");

        // incident_dashboard composes both views — no circular reference exists
        addView("incident_dashboard", "FROM error_triage, suspicious_ips");

        // This should NOT throw a circular view reference error
        LogicalPlan result = replaceViews(query("FROM incident_dashboard"));
        assertNotNull("incident_dashboard should resolve without circular reference errors", result);
        assertNoPlanConsistencyFailures(result, "incident_dashboard");
    }

    /**
     * Tests that composing two views in a parent view does not produce a false circular reference
     * when a wildcard in one view's subquery happens to match the sibling view's name, provided
     * the sibling view uses self-exclusion to avoid genuine self-reference.
     * <p>
     * Before the fix, the {@code seenViews} set was polluted by sibling view names from the outer
     * scope, causing the wildcard resolution inside {@code error_view} to see {@code svc-auth-failures}
     * as already visited even though it was only a sibling, not an ancestor.
     */
    public void testFalseCircularReferenceWhenWildcardMatchesSiblingViewName() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        addIndex("svc-gateway-logs");
        addIndex("svc-auth-logs");

        // error_view uses inline subqueries, one references svc-auth-*
        addView(
            "error_view",
            "FROM (FROM svc-gateway-* | WHERE http_status >= 500 | KEEP @timestamp, http_status),"
                + "(FROM svc-auth-* | WHERE http_status >= 500 | KEEP @timestamp, http_status)"
        );

        // svc-auth-failures is a view whose NAME matches the svc-auth-* pattern.
        // It self-excludes to avoid genuine self-reference via wildcard.
        addView("svc-auth-failures", "FROM svc-auth-*,-svc-auth-failures | STATS attempts = COUNT(*) BY source_ip");

        // dashboard composes both views — no circular reference exists
        addView("dashboard", "FROM error_view, svc-auth-failures");

        // This should NOT throw a circular view reference error
        LogicalPlan result = replaceViews(query("FROM dashboard"));
        assertNotNull("dashboard should resolve without circular reference errors", result);

        // The wildcard svc-auth-* inside error_view's subquery no longer matches the view svc-auth-failures at
        // all (SETTINGS_SCOPED_AT_VIEW_BOUNDARIES): a wildcard inside a view body only matches indices, so no
        // nested branching view appears and no wildcard match can be mistaken for a circular reference.
        assertFalse("Expected no nested branching view in: " + result, containsNestedBranchPlan(result));
        assertNoPlanConsistencyFailures(result, "dashboard");
    }

    /**
     * Tests that a view whose name matches its own wildcard pattern IS correctly detected as
     * a circular self-reference when it does NOT use self-exclusion.
     */
    public void testGenuineSelfReferenceViaWildcardInComposedView() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        addIndex("svc-auth-logs");

        // svc-auth-failures queries FROM svc-auth-*, which matches its own name — but a wildcard inside a view
        // body only matches indices (SETTINGS_SCOPED_AT_VIEW_BOUNDARIES), so no self-reference arises: the body
        // resolves to the svc-auth-* index pattern as written. Self-reference remains detected for exact names
        // (see testCircularViewSelfReference).
        addView("svc-auth-failures", "FROM svc-auth-* | STATS attempts = COUNT(*) BY source_ip");

        assertThat(
            replaceViews(query("FROM svc-auth-failures")),
            matchesPlan(query("FROM svc-auth-* | STATS attempts = COUNT(*) BY source_ip"))
        );
    }

    /**
     * Reproduces <a href="https://github.com/elastic/elasticsearch/issues/146097">#146097</a>:
     * a subquery-based view composed with a simple view that shares a wildcard index pattern
     * incorrectly triggers a "circular view reference" error.
     * <p>
     * view_x uses subqueries touching two wildcard patterns. view_y is a simple view on one of
     * the same patterns. Neither references the other, so composing them in view_xy should not
     * produce a circular reference error.
     */
    public void testFalseCircularReferenceFromSharedWildcardPattern_Issue146097() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        addIndex("app-events-001");
        addIndex("auth-events-001");

        // view_x: subqueries touching both patterns
        addView("view_x", "FROM (FROM app-events-* | KEEP msg, level), (FROM auth-events-* | KEEP msg, level)");

        // view_y: simple view on one of the same patterns
        addView("view_y", "FROM auth-events-* | KEEP msg, level");

        // Compose both views
        addView("view_xy", "FROM view_x, view_y");

        // Before the fix this threw: "circular view reference 'view_y': view_xy -> view_x -> view_y"
        LogicalPlan result = replaceViews(query("FROM view_xy"));
        assertNotNull("view_xy should resolve without circular reference errors", result);
        assertNoPlanConsistencyFailures(result, "view_xy");
    }

    public void testModifiedViewDepth() {
        try (
            InMemoryViewService customViewService = viewService.withSettings(
                Settings.builder().put(ViewResolver.MAX_VIEW_DEPTH_SETTING.getKey(), 1).build()
            )
        ) {
            customViewService.addIndex(projectId, "emp");
            addView("view1", "FROM emp", customViewService);
            addView("view2", "FROM view1", customViewService);
            addView("view3", "FROM view2", customViewService);

            InMemoryViewResolver customViewResolver = customViewService.getViewResolver();
            {
                PlainActionFuture<ViewResolver.ViewResolutionResult> future = new PlainActionFuture<>();
                customViewResolver.replaceViews(query("FROM view2"), null, true, false, this::parse, ViewBoundaryPreservation.NONE, future);
                // FROM view2 should fail
                Exception e = expectThrows(VerificationException.class, future::actionGet);
                assertThat(e.getMessage(), startsWith("The maximum allowed view depth of 1 has been exceeded"));
            }
            // But FROM view1 should work
            {
                PlainActionFuture<ViewResolver.ViewResolutionResult> future = new PlainActionFuture<>();
                customViewResolver.replaceViews(query("FROM view1"), null, true, false, this::parse, ViewBoundaryPreservation.NONE, future);
                // Run the same compaction (and ViewShadowRelation strip) the production pipeline does.
                LogicalPlan rewritten = COMPACTION.apply(future.actionGet().plan());
                assertThat(rewritten, matchesPlan(query("FROM emp")));
            }
        } catch (Exception e) {
            throw new AssertionError("unexpected exception", e);
        }
    }

    public void testViewCountExceeded() {
        for (int i = 0; i < ViewService.MAX_VIEWS_COUNT_SETTING.getDefault(Settings.EMPTY); i++) {
            addView("view" + i, "FROM emp");
        }

        // FROM view11 should fail
        Exception e = expectThrows(Exception.class, () -> addView("viewx", "FROM emp"));
        assertThat(e.getMessage(), containsString("cannot add view, the maximum number of views is reached: 500"));
    }

    public void testModifiedViewCount() {
        try (
            InMemoryViewService customViewService = viewService.withSettings(
                Settings.builder().put(ViewService.MAX_VIEWS_COUNT_SETTING.getKey(), 1).build()
            )
        ) {
            addView("view1", "FROM emp", customViewService);

            // View2 should fail
            Exception e = expectThrows(Exception.class, () -> addView("view2", "FROM emp", customViewService));
            assertThat(e.getMessage(), containsString("cannot add view, the maximum number of views is reached: 1"));
        } catch (Exception e) {
            throw new AssertionError("unexpected exception", e);
        }
    }

    public void testViewLengthExceeded() {
        addView("view1", "FROM short");

        // Long view definition should fail
        Exception e = expectThrows(
            Exception.class,
            () -> addView("viewx", "FROM " + "a".repeat(Math.max(0, ViewService.MAX_VIEW_LENGTH_SETTING.getDefault(Settings.EMPTY))))
        );
        assertThat(e.getMessage(), containsString("view query is too large: 10005 characters, the maximum allowed is 10000"));
    }

    public void testModifiedViewLength() {
        try (
            InMemoryViewService customViewService = viewService.withSettings(
                Settings.builder().put(ViewService.MAX_VIEW_LENGTH_SETTING.getKey(), 6).build()
            )
        ) {
            addView("view1", "FROM a", customViewService);

            // Just one character longer should fail
            Exception e = expectThrows(Exception.class, () -> addView("view2", "FROM aa", customViewService));
            assertThat(e.getMessage(), containsString("view query is too large: 7 characters, the maximum allowed is 6"));
        } catch (Exception e) {
            throw new AssertionError("unexpected exception", e);
        }
    }

    public void testDescriptionRoundTrip() {
        addView("view1", "FROM a", "A useful view");
        View stored = viewService.get(projectId, "view1");
        assertThat(stored.description(), equalTo("A useful view"));
        assertThat(stored.query(), equalTo("FROM a"));
    }

    public void testDescriptionIsOptional() {
        addView("view1", "FROM a");
        assertNull(viewService.get(projectId, "view1").description());
    }

    public void testDescriptionLengthExceeded() {
        String tooLong = "x".repeat(ViewService.MAX_VIEW_DESCRIPTION_LENGTH + 1);
        expectThrows(
            Exception.class,
            containsString(
                "view description is too large: "
                    + tooLong.length()
                    + " characters, the maximum allowed is "
                    + ViewService.MAX_VIEW_DESCRIPTION_LENGTH
            ),
            () -> addView("view1", "FROM a", tooLong)
        );
    }

    public void testViewWithDateMathInBody() {
        addDateMathIndex("logs-");
        addView("view1", "FROM <logs-{now/d}>");
        LogicalPlan plan = query("FROM view1");
        assertThat(replaceViews(plan), matchesPlan(query("FROM <logs-{now/d}>")));
    }

    public void testNestedViewWithDateMathInBody() {
        addDateMathIndex("logs-");
        addView("view1", "FROM <logs-{now/d}>");
        addView("view2", "FROM view1");
        LogicalPlan plan = query("FROM view2");
        assertThat(replaceViews(plan), matchesPlan(query("FROM <logs-{now/d}>")));
    }

    public void testViewWithDateMathAndPipeInBody() {
        addDateMathIndex("logs-");
        addView("view1", "FROM <logs-{now/d}> | WHERE log.level == \"error\"");
        LogicalPlan plan = query("FROM view1");
        assertThat(replaceViews(plan), matchesPlan(query("FROM <logs-{now/d}> | WHERE log.level == \"error\"")));
    }

    public void testDateMathResolvesToViewName() {
        var date = LocalDate.ofInstant(Instant.now(), ZoneOffset.UTC);
        var resolvedName = DateTimeFormatter.ofPattern("'view-'yyyy.MM.dd", Locale.ROOT).format(date);
        addView(resolvedName, "FROM emp");
        try {
            LogicalPlan plan = query("FROM <view-{now/d{yyyy.MM.dd}}>");
            assertThat(replaceViews(plan), matchesPlan(query("FROM emp")));
        } catch (AssertionError e) {
            assumeTrue("Date must stay the same during the test", Objects.equals(date, LocalDate.ofInstant(Instant.now(), ZoneOffset.UTC)));
            throw e;
        }
    }

    public void testDateMathAlongsideConcreteView() {
        var date = LocalDate.ofInstant(Instant.now(), ZoneOffset.UTC);
        var resolvedName = DateTimeFormatter.ofPattern("'logs-'yyyy.MM.dd", Locale.ROOT).format(date);
        addIndex(resolvedName);
        addView("view1", "FROM emp");
        try {
            LogicalPlan plan = query("FROM <logs-{now/d{yyyy.MM.dd}}>, view1");
            assertThat(replaceViews(plan), matchesPlan(query("FROM <logs-{now/d{yyyy.MM.dd}}>,emp")));
        } catch (AssertionError e) {
            assumeTrue("Date must stay the same during the test", Objects.equals(date, LocalDate.ofInstant(Instant.now(), ZoneOffset.UTC)));
            throw e;
        }
    }

    public void testDateMathAlongsideViewWildcard() {
        var date = LocalDate.ofInstant(Instant.now(), ZoneOffset.UTC);
        var resolvedName = DateTimeFormatter.ofPattern("'logs-'yyyy.MM.dd", Locale.ROOT).format(date);
        addIndex(resolvedName);
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        try {
            LogicalPlan plan = query("FROM <logs-{now/d{yyyy.MM.dd}}>, view*");
            assertThat(replaceViews(plan), matchesPlan(query("FROM <logs-{now/d{yyyy.MM.dd}}>,emp1,emp2")));
        } catch (AssertionError e) {
            assumeTrue("Date must stay the same during the test", Objects.equals(date, LocalDate.ofInstant(Instant.now(), ZoneOffset.UTC)));
            throw e;
        }
    }

    public void testDateMathAlongsideViewWithPipeBody() {
        var date = LocalDate.ofInstant(Instant.now(), ZoneOffset.UTC);
        var resolvedName = DateTimeFormatter.ofPattern("'logs-'yyyy.MM.dd", Locale.ROOT).format(date);
        addIndex(resolvedName);
        addView("view1", "FROM emp | WHERE emp.age > 30");
        try {
            LogicalPlan plan = query("FROM <logs-{now/d{yyyy.MM.dd}}>, view1");
            LogicalPlan rewritten = replaceViews(plan);
            assertThat(rewritten, instanceOf(UnionAll.class));
            List<LogicalPlan> subqueries = rewritten.children();
            assertThat(subqueries.size(), equalTo(2));
            assertThat(subqueries.getFirst(), matchesPlan(query("FROM <logs-{now/d{yyyy.MM.dd}}>")));
            assertThat(subqueries.get(1), matchesPlan(query("FROM emp | WHERE emp.age > 30")));
        } catch (AssertionError e) {
            assumeTrue("Date must stay the same during the test", Objects.equals(date, LocalDate.ofInstant(Instant.now(), ZoneOffset.UTC)));
            throw e;
        }
    }

    public void testSerializationSubqueryWithSourceFromViewQuery() {
        // This test verifies that view sources are correctly tagged with their view name
        // and that the Configuration contains the view queries, allowing proper deserialization.
        //
        // For example, if a view is defined as "FROM employees | EVAL x = ABS(salary)" and the
        // outer query is "FROM v", the expressions from the view will have Source positions
        // that exceed the length of "FROM v". Without the view name tagging and view queries
        // in Configuration, this would cause deserialization to fail.

        String viewName = "my_view";
        String viewQuery = "FROM employees | EVAL x = ABS(salary)";
        String shortOuterQuery = "FROM v";

        // "FROM employees | EVAL x = " is 26 characters (0-indexed 0-25)
        // "ABS(salary)" starts at index 26 (0-indexed), column 27 (1-indexed)
        // The Source constructor takes (line, charPositionInLine, text) where charPositionInLine is 0-indexed
        Source sourceFromView = new Source(1, 26, "ABS(salary)");

        // Create an expression with this source - Abs writes source().writeTo(out)
        Literal literalArg = new Literal(Source.EMPTY, 42, DataType.INTEGER);
        Abs absExpr = new Abs(sourceFromView, literalArg);

        // Wrap in an Eval plan to make it serializable
        LogicalPlan child = EsRelationSerializationTests.randomEsRelation();
        Alias alias = new Alias(Source.EMPTY, "x", absExpr);
        Eval eval = new Eval(Source.EMPTY, child, List.of(alias));

        // Test 1: Without view name tagging, this should fail
        Configuration configWithoutViewQueries = ConfigurationTestUtils.randomConfiguration(shortOuterQuery);
        Exception e = expectThrows(
            Exception.class,
            () -> SerializationTestUtils.serializeDeserialize(
                eval,
                PlanStreamOutput::writeNamedWriteable,
                in -> in.readNamedWriteable(LogicalPlan.class),
                configWithoutViewQueries
            )
        );
        assertThat(e.getMessage(), containsString("overrun query size"));

        // Test 2: With view name tagging AND view queries in Configuration, this should work
        Source taggedSource = sourceFromView.withViewName(viewName);
        Abs taggedAbsExpr = new Abs(taggedSource, literalArg);
        Alias taggedAlias = new Alias(Source.EMPTY, "x", taggedAbsExpr);
        Eval taggedEval = new Eval(Source.EMPTY, child, List.of(taggedAlias));

        Configuration configWithViewQueries = ConfigurationTestUtils.randomConfiguration(shortOuterQuery)
            .withViewQueries(Map.of(viewName, viewQuery));
        SerializationTestUtils.serializeDeserialize(
            taggedEval,
            PlanStreamOutput::writeNamedWriteable,
            in -> in.readNamedWriteable(LogicalPlan.class),
            configWithViewQueries
        );
    }

    // --- Behavioral test: views combined with subqueries ---

    public void testViewInsideSubqueryIsResolved() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        addView("my_view", "FROM emp | WHERE emp.age > 30");
        // Parser produces a plain UnionAll for "FROM index, (FROM subquery)" syntax
        LogicalPlan plan = query("FROM emp2, (FROM my_view)");
        assertThat(plan, instanceOf(UnionAll.class));
        assertThat("Parser should produce plain UnionAll, not BranchPlan", plan, not(instanceOf(BranchPlan.class)));

        // ViewResolver should recurse into the plain UnionAll and resolve my_view
        LogicalPlan rewritten = replaceViews(plan);
        // The top-level UnionAll should be replaced by BranchPlan because it contains a named subquery from the resolved view
        assertThat("Top-level UnionAll should be re-written to BranchPlan with view name", rewritten, instanceOf(BranchPlan.class));
        // After resolution, the subquery's UnresolvedRelation[my_view] should become
        // the view definition: FROM emp | WHERE emp.age > 30
        List<LogicalPlan> children = rewritten.children();
        assertThat(children.size(), equalTo(2));
        // One child should match the resolved view definition, the other should be emp2
        assertThat(children, containsInAnyOrder(matchesPlan(query("FROM emp | WHERE emp.age > 30")), matchesPlan(query("FROM emp2"))));
    }

    public void testSubqueryInsideViewIsResolved() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        addView("my_view", "FROM emp1, (FROM emp3 | WHERE emp.age > 35) | WHERE emp.age > 30");
        // Parser produces a plain UnionAll for "FROM index, (FROM subquery)" syntax
        LogicalPlan plan = query("FROM emp2, (FROM my_view)");
        assertThat(plan, instanceOf(UnionAll.class));
        assertThat("Parser should produce plain UnionAll, not BranchPlan", plan, not(instanceOf(BranchPlan.class)));

        // ViewResolver should recurse into the plain UnionAll and resolve my_view
        LogicalPlan rewritten = replaceViews(plan);
        // The top-level UnionAll is replaced by a BranchPlan as a result of compacting the nested subqueries
        assertThat(rewritten, instanceOf(UnionAll.class));
        assertThat("Top-level UnionAll should be re-written to BranchPlan with view name", rewritten, instanceOf(BranchPlan.class));
        // After resolution, the subquery's UnresolvedRelation[my_view] should become
        // the view definition: FROM emp1 | WHERE emp.age > 30
        List<LogicalPlan> children = rewritten.children();
        assertThat(children.size(), equalTo(2));
        // One child should match the resolved view definition, the other should be emp2
        assertThat(
            children,
            containsInAnyOrder(
                matchesPlan(query("FROM emp1, (FROM emp3 | WHERE emp.age > 35) | WHERE emp.age > 30")),
                matchesPlan(query("FROM emp2"))
            )
        );
    }

    public void testViewNamedInUnionAll() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        addView("my_view1", "FROM emp1 | WHERE emp.age > 30");
        addView("my_view2", "FROM emp2 | WHERE emp.age > 30");
        // Parser produces a plain UnionAll for "FROM index, (FROM subquery)" syntax
        LogicalPlan plan = query("FROM (FROM my_view1), (FROM my_view2)");
        assertThat(plan, instanceOf(UnionAll.class));
        assertThat("Parser should produce plain UnionAll, not BranchPlan", plan, not(instanceOf(BranchPlan.class)));

        // ViewResolver should recurse into the plain UnionAll and resolve my_view
        LogicalPlan rewritten = replaceViews(plan);
        // The top-level UnionAll is replaced by a BranchPlan as a result of compacting the nested subqueries
        assertThat(
            "Top-level UnionAll should changed to include view names after view resolution",
            rewritten,
            instanceOf(BranchPlan.class)
        );
        // The names should match the correct sub-plans
        BranchPlan namedUnionAll = (BranchPlan) rewritten;
        for (Map.Entry<String, LogicalPlan> entry : namedUnionAll.namedSubqueries().entrySet()) {
            if (entry.getKey().equals("my_view1")) {
                assertThat(entry.getValue(), matchesPlan(query("FROM emp1 | WHERE emp.age > 30")));
            } else if (entry.getKey().equals("my_view2")) {
                assertThat(entry.getValue(), matchesPlan(query("FROM emp2 | WHERE emp.age > 30")));
            } else {
                fail("Unexpected named sub-plan: " + entry);
            }
        }
    }

    public void testIndexCompactionWithNestedViewSubqueries() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        addView("my_view1", "FROM emp1 | WHERE emp.age > 30");
        addView("my_view2", "FROM emp2, my_view1");
        addView("my_view3", "FROM emp3, my_view2");
        addView("my_view4", "FROM emp4, my_view3");
        LogicalPlan plan = query("FROM emp5, my_view4");
        assertThat(plan, instanceOf(UnresolvedRelation.class));

        // ViewResolver should recurse into the plain UnionAll and resolve my_view
        LogicalPlan rewritten = replaceViews(plan);
        // The top-level UnionAll is replaced by a BranchPlan as a result of compacting the nested subqueries
        assertThat(
            "Top-level UnionAll should changed to include view names after view resolution",
            rewritten,
            instanceOf(BranchPlan.class)
        );
        // The names should match the correct sub-plans
        BranchPlan namedUnionAll = (BranchPlan) rewritten;
        for (Map.Entry<String, LogicalPlan> entry : namedUnionAll.namedSubqueries().entrySet()) {
            if (entry.getKey() == null || entry.getKey().equals("main")) {
                assertThat(entry.getValue(), matchesPlan(query("FROM emp5, emp4, emp3, emp2")));
            } else if (entry.getKey().equals("my_view1")) {
                assertThat(entry.getValue(), matchesPlan(query("FROM emp1 | WHERE emp.age > 30")));
            } else {
                fail("Unexpected named sub-plan: " + entry);
            }
        }
    }

    /**
     * When CPS is enabled and a wildcard matches only views (no local indexes), the wildcard is still preserved
     * as an unresolved pattern because remote projects may have matching indexes.
     */
    public void testCPSWildcardPreservedWhenOnlyViewsMatch() {
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        addView("view3", "FROM emp3");
        LogicalPlan plan = query("FROM view*");
        // Without CPS: wildcard is fully replaced (no unresolved pattern)
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp1, emp2, emp3")));
        // With CPS: wildcard is preserved alongside the resolved views
        assertThat(replaceViewsWithCPS(plan), matchesPlan(query("FROM emp1, emp2, emp3, view*")));
    }

    /**
     * When CPS is enabled and a wildcard matches views with pipe bodies (no local indexes), the wildcard is preserved.
     */
    public void testCPSWildcardPreservedWithPipeBodiesWhenOnlyViewsMatch() {
        addView("view_1", "FROM emp1 | WHERE emp.age > 30");
        addView("view_2", "FROM emp2 | WHERE emp.age < 40");
        addView("view_3", "FROM emp3 | WHERE emp.salary > 50000");
        LogicalPlan plan = query("FROM view*");
        // Without CPS: 3 subqueries (just the views)
        LogicalPlan withoutCPS = replaceViews(plan);
        assertThat(withoutCPS, instanceOf(BranchPlan.class));
        assertThat(withoutCPS.children().size(), equalTo(3));
        // With CPS: 4 subqueries (3 views + the preserved wildcard)
        LogicalPlan withCPS = replaceViewsWithCPS(plan);
        assertThat(withCPS, instanceOf(BranchPlan.class));
        assertThat(withCPS.children().size(), equalTo(4));
        assertThat(
            withCPS.children(),
            containsInAnyOrder(
                matchesPlan(query("FROM view*")),
                matchesPlan(query("FROM emp1 | WHERE emp.age > 30")),
                matchesPlan(query("FROM emp2 | WHERE emp.age < 40")),
                matchesPlan(query("FROM emp3 | WHERE emp.salary > 50000"))
            )
        );
    }

    /**
     * When CPS is enabled and a wildcard already matches a local index alongside views, the wildcard is preserved
     * (same as without CPS in this case).
     */
    public void testCPSWildcardWithIndexMatchBehavesLikeNonCPS() {
        addIndex("viewX");
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp2");
        addView("view3", "FROM emp3");
        LogicalPlan plan = query("FROM view*");
        // Both should preserve the wildcard since there's a matching local index
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp1,emp2,emp3,view*")));
        assertThat(replaceViewsWithCPS(plan), matchesPlan(query("FROM emp1,emp2,emp3,view*")));
    }

    /**
     * CPS does not affect concrete (non-wildcard) view references — they are still fully replaced.
     * This is because we separately report the view names to the index resolution layer for CPS anyway.
     */
    public void testCPSConcreteViewFullyReplaced() {
        addView("view1", "FROM emp1");
        LogicalPlan plan = query("FROM view1");
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp1")));
        assertThat(replaceViewsWithCPS(plan), matchesPlan(query("FROM emp1")));
    }

    /**
     * When CPS is enabled and nested views use wildcards that match only views, wildcards are preserved.
     */
    public void testCPSNestedWildcardPreserved() {
        addView("view_1", "FROM emp1");
        addView("view_2", "FROM emp2");
        addView("view_3", "FROM emp3");
        addView("view_1_2", "FROM view_1, view_2");
        addView("view_1_3", "FROM view_1, view_3");
        LogicalPlan plan = query("FROM view_1_*");
        // Without CPS: wildcard fully replaced
        assertThat(replaceViews(plan), matchesPlan(query("FROM (FROM emp1,emp2),emp1,emp3")));
        // With CPS: wildcard preserved
        assertThat(replaceViewsWithCPS(plan), matchesPlan(query("FROM (FROM emp1,emp2),emp1,emp3,view_1_*")));
    }

    /**
     * When CPS is enabled and nested views use wildcards that match only views, wildcards are preserved.
     */
    public void testCPSNestedWildcardPreservedWithCompaction() {
        addView("view_1", "FROM emp1");
        addView("view_2", "FROM emp2");
        addView("view_3", "FROM emp3");
        addView("view_4", "FROM emp4");
        addView("view_x1", "FROM view_1, view_2");
        addView("view_x2", "FROM view_3, view_4");
        LogicalPlan plan = query("FROM view_x*");
        // Without CPS: wildcard fully replaced
        assertThat(replaceViews(plan), matchesPlan(query("FROM emp1,emp2,emp3,emp4")));
        // With CPS: wildcard preserved
        assertThat(replaceViewsWithCPS(plan), matchesPlan(query("FROM emp1,emp2,emp3,emp4,view_x*")));
    }

    /*
     * Test that de-duplication only works when identical indices start out in the same index-pattern,
     * not when they come from views, which should act like separate indexes.
     */
    public void testCompactionWithRepeatingView() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        addView("view1", "FROM emp1");
        addView("view2", "FROM emp1, emp1");
        addIndex("emp1");
        // Tests with view containing single index
        assertThat(replaceViews(query("FROM view1")), matchesPlan(query("FROM emp1")));
        assertThat(replaceViews(query("FROM view1,view1")), matchesPlan(query("FROM emp1")));
        assertThat(replaceViews(query("FROM view1, view1, view1, view1")), matchesPlan(query("FROM emp1")));
        assertThat(replaceViews(query("FROM emp1,view1")), matchesPlan(query("FROM emp1, (FROM emp1)")));
        assertThat(replaceViews(query("FROM view1, emp1")), matchesPlan(query("FROM (FROM emp1), emp1")));
        assertThat(replaceViews(query("FROM emp1, view1, emp1")), matchesPlan(query("FROM emp1, (FROM emp1), emp1")));
        assertThat(replaceViews(query("FROM emp1, view1, emp1, emp1")), matchesPlan(query("FROM emp1, (FROM emp1), emp1, emp1")));
        // Tests with view containing repeating index
        assertThat(replaceViews(query("FROM view2")), matchesPlan(query("FROM emp1,emp1")));
        assertThat(replaceViews(query("FROM view2,view2")), matchesPlan(query("FROM emp1,emp1")));
        assertThat(replaceViews(query("FROM view2, view2, view2, view2")), matchesPlan(query("FROM emp1,emp1")));
        assertThat(replaceViews(query("FROM emp1,view2")), matchesPlan(query("FROM emp1, (FROM emp1,emp1)")));
        assertThat(replaceViews(query("FROM view2, emp1")), matchesPlan(query("FROM (FROM emp1,emp1), emp1")));
        assertThat(replaceViews(query("FROM emp1, view2, emp1")), matchesPlan(query("FROM emp1, (FROM emp1, emp1), emp1")));
        assertThat(replaceViews(query("FROM emp1, view2, emp1, emp1")), matchesPlan(query("FROM emp1, (FROM emp1, emp1), emp1, emp1")));
    }

    /**
     * Regression test for wildcard-based view resolution where both an index and a view sourcing
     * that same index match the wildcard. The wildcard should produce two independent copies of the
     * underlying index data — one via the direct wildcard match and one via the view — mirroring
     * the behaviour of an explicit {@code FROM logs-1, logs-2} query.
     * <p>
     * Setup: index {@code logs-1}, view {@code logs-2 = FROM logs-1}.
     * <ul>
     *   <li>{@code FROM logs-1, logs-2} — explicit form: the view resolves to {@code FROM logs-1},
     *       and since the explicit pattern also names {@code logs-1}, the two share the same source
     *       index. They must remain as separate branches to preserve the duplicate.</li>
     *   <li>{@code FROM logs-*} — wildcard form: the wildcard matches both {@code logs-1} (index)
     *       and {@code logs-2} (view). The view's resolved {@code UnresolvedRelation("logs-1")} must
     *       NOT be merged with the retained {@code UnresolvedRelation("logs-*")} pattern, because
     *       {@code logs-*} matches {@code logs-1} and merging would cause index-resolution to
     *       deduplicate the overlap, silently dropping one copy.</li>
     * </ul>
     */
    public void testWildcardAndViewSharingSourceIndexProduceTwoCopies() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        addIndex("logs-1");
        addView("logs-2", "FROM logs-1");
        // Explicit form: already worked correctly before the fix — kept as a regression guard.
        assertThat(replaceViews(query("FROM logs-1, logs-2")), matchesPlan(query("FROM logs-1, (FROM logs-1)")));
        // Wildcard form: was broken before the fix — wildcard and view's source were incorrectly merged.
        assertThat(replaceViews(query("FROM logs-*")), matchesPlan(query("FROM (FROM logs-1), logs-*")));
    }

    /**
     * Further testing of the de-duplication fix.
     * This test is designed to mimic the test csv-spec:views.compactedNestedViewWithIndexGivesTripleCopies
     */
    public void testCompactedNestedRepeating() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        addView("employees_all", "FROM employees");
        addView("employees_extra", "FROM employees, employees_all");
        addIndex("employees");
        assertThat(replaceViews(query("FROM employees_all")), matchesPlan(query("FROM employees")));
        assertThat(
            replaceViews(query("FROM employees_all | STATS count=COUNT()")),
            matchesPlan(query("FROM employees | STATS count=COUNT()"))
        );
        assertThat(
            replaceViews(query("FROM employees, employees_all | STATS count=COUNT()")),
            matchesPlan(query("FROM employees, (FROM employees) | STATS count=COUNT()"))
        );
        assertThat(
            replaceViews(query("FROM employees_all, employees_all | STATS count=COUNT()")),
            matchesPlan(query("FROM employees | STATS count=COUNT()"))
        );
        assertThat(
            replaceViews(query("FROM employees_extra | STATS count=COUNT()")),
            matchesPlan(query("FROM employees, (FROM employees) | STATS count=COUNT()"))
        );
        // Nested BranchPlans that only contain UnresolvedRelations are flattened into the parent,
        // so the nested structure is eliminated and each UnresolvedRelation becomes a separate branch.
        assertThat(
            replaceViews(query("FROM employees, employees_extra | STATS count=COUNT()")),
            matchesPlan(query("FROM employees, (FROM employees), (FROM employees) | STATS count=COUNT()"))
        );
        assertThat(
            replaceViews(query("FROM employees_extra | STATS count=COUNT()")),
            matchesPlan(query("FROM employees, (FROM employees) | STATS count=COUNT()"))
        );
    }

    /**
     * Reproduces a bug in {@code mergeUnresolvedRelationEntries} where {@code hasPatternDuplicates}
     * only checks whole-pattern equality, not individual index name overlap. Two inner VUAs can each
     * contribute a bare {@link UnresolvedRelation} with different whole patterns (e.g. "emp1,emp2"
     * vs "emp1,emp3") that share an individual index ("emp1"). After flattening,
     * {@code mergeUnresolvedRelationEntries} merges them into "emp1,emp2,emp1,emp3" because the
     * whole patterns differ — but IndexResolution would then deduplicate "emp1", losing data.
     */
    public void testFlattenedBranchPlanWithOverlappingIndices() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        // Non-compactable views (have WHERE) that force ViewSubquery branches
        addView("view_x", "FROM emp1 | WHERE emp.age > 30");
        addView("view_y", "FROM emp1 | WHERE emp.salary > 50000");
        // Each of these resolves to a VUA with a bare UnresolvedRelation("emp1,emp2") or
        // UnresolvedRelation("emp1,emp3") plus a ViewSubquery for the non-compactable view
        addView("view_a", "FROM emp2, emp1, view_x");
        addView("view_b", "FROM emp3, emp1, view_y");
        addIndex("emp1");
        addIndex("emp2");
        addIndex("emp3");

        // Query FROM view_a, view_b produces a VUA with two inner VUAs.
        // tryFlattenBranchPlan lifts the entries. The bare UnresolvedRelations "emp1,emp2" and
        // "emp1,emp3" share "emp1" — merging them would lose data.
        LogicalPlan result = replaceViews(query("FROM view_a, view_b"));
        assertThat(result, instanceOf(BranchPlan.class));
        BranchPlan vua = (BranchPlan) result;

        // Count how many branches resolve to a bare UnresolvedRelation containing "emp1"
        // If the bug is present, the UnresolvedRelations get merged into one, losing the second copy of emp1
        long urBranchesWithEmp1 = vua.namedSubqueries()
            .values()
            .stream()
            .filter(p -> p instanceof UnresolvedRelation)
            .map(p -> ((UnresolvedRelation) p).indexPattern().indexPattern())
            .filter(pattern -> Arrays.asList(pattern.split(",")).contains("emp1"))
            .count();

        assertThat(
            "emp1 should appear in at least 2 separate UnresolvedRelation branches to preserve view semantics, "
                + "but mergeUnresolvedRelationEntries merged them because hasPatternDuplicates only checks whole patterns. "
                + "VUA entries: "
                + vua.namedSubqueries(),
            urBranchesWithEmp1,
            greaterThanOrEqualTo(2L)
        );
    }

    /**
     * Reproduces an issue when a view expands to a concrete index (e.g. {@code my-view = FROM source-index}) and the
     * same query also references an alias that points to the same index (e.g. {@code source-alias}),
     * the two branches must NOT be merged into a single {@link UnresolvedRelation} — doing so
     * would cause field-caps to deduplicate {@code source-alias} into {@code source-index} and
     * silently drop one copy of the data.
     */
    public void testViewAndAliasPointingToSameIndexProduceTwoCopies() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        assumeTrue("Requires views alias deduplication bugfix", EsqlCapabilities.Cap.VIEWS_ALIAS_DEDUPLICATION_BUGFIX.isEnabled());
        addIndex("source-index");
        addAlias("source-alias", "source-index");
        addView("my-view", "FROM source-index");
        // FROM my-view, source-alias: my-view expands to FROM source-index.
        // source-alias is an alias for source-index, so both branches point to the same underlying
        // index. Merging them into a single UnresolvedRelation would cause field-caps to deduplicate
        // the data (1 copy instead of 2). The fix keeps them as separate branches.
        //
        // We test the state AFTER view-resolution + phase-1 compaction (preIndexResolution), which
        // is exactly what EsqlSession feeds to PreAnalyzer / field-caps. Phase-2 compaction
        // (postIndexResolution) only runs after ResolveTable, at which point UnresolvedRelations
        // have already become EsRelations and the merge step is a no-op.
        LogicalPlan resolved = replaceViewsWithoutCompaction(query("FROM my-view, source-alias"), viewResolver);
        LogicalPlan compacted = ViewCompaction.preIndexResolution(resolved);
        // Before the fix, compacted was a single UR("source-index,source-alias") — the two branches
        // were merged and field-caps would deduplicate them. After the fix it must be a BranchPlan
        // with two separate children.
        assertThat(compacted, instanceOf(BranchPlan.class));
        assertThat(compacted.children().size(), equalTo(2));
    }

    /**
     * A {@code LET} named subquery keys its branch by its name, but a view of the same name can sit at the same level: the named subquery
     * shadows the view only where the name is written, so a wildcard still reaches the view. A view's key is recorded
     * verbatim and asserted unique, and the named subquery comes first, so the named subquery's key must step aside for the view's.
     */
    public void testLetBindingKeyStepsAsideForSameNamedView() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        addIndex("let-key-index");
        addView("let_key_view", "FROM let-key-index | LIMIT 1");
        var statement = TEST_PARSER.createStatement("LET let_key_view = (FROM let-key-index | LIMIT 2); FROM let_key_view, let_key_v*");
        LogicalPlan substituted = LetResolver.resolve(statement.plan(), statement.letBindings(), ViewResolver.DEFAULT_MAX_PLAN_NODES_COUNT);

        LogicalPlan compacted = ViewCompaction.preIndexResolution(replaceViewsWithoutCompaction(substituted, viewResolver));

        BranchPlan branches = as(compacted, BranchPlan.class);
        assertThat(branches.namedSubqueries().keySet(), contains("let_key_view~2", "let_key_view"));
        assertThat(branches.branchIdentity("let_key_view~2"), equalTo(BranchIdentity.SUBQUERY));
        assertThat(branches.branchIdentity("let_key_view").isView(), is(true));
    }

    /**
     * Variant of {@link #testViewAndAliasPointingToSameIndexProduceTwoCopies} where it is the
     * <em>view body</em> that references the alias, not the outer query.
     * <p>
     * Query: {@code FROM source-index, my-view} where {@code my-view = FROM source-alias} and
     * {@code source-alias → source-index}. After view resolution {@code my-view} expands to
     * {@code FROM source-alias}, so the query's two branches are {@code source-index} and
     * {@code source-alias}. These must NOT be merged — merging would produce a single
     * {@link UnresolvedRelation} whose field-caps call deduplicates the alias into the backing index
     * and silently returns only one copy of the data.
     */
    public void testIndexAndViewWithAliasBodyPointingToSameIndexProduceTwoCopies() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        assumeTrue("Requires views alias deduplication bugfix", EsqlCapabilities.Cap.VIEWS_ALIAS_DEDUPLICATION_BUGFIX.isEnabled());
        addIndex("source-index");
        addAlias("source-alias", "source-index");
        addView("my-view", "FROM source-alias");
        LogicalPlan resolved = replaceViewsWithoutCompaction(query("FROM source-index, my-view"), viewResolver);
        LogicalPlan compacted = ViewCompaction.preIndexResolution(resolved);
        assertThat(compacted, instanceOf(BranchPlan.class));
        assertThat(compacted.children().size(), equalTo(2));
    }

    /**
     * Tests a 12x10 matrix of nesting depth x branching width with compactable views.
     * Compactable views are simple aliases (just {@code FROM <target>}), which the ViewResolver
     * compacts into a single FROM clause, eliminating any FORK branching.
     * Nesting depths beyond the max view depth (default 10) hit a depth limit error.
     */
    public void testCompactableViewNestingBranchingMatrix() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        int maxViewDepth = ViewResolver.MAX_VIEW_DEPTH_SETTING.getDefault(Settings.EMPTY);
        try (var matrixService = matrixViewService()) {
            var matrixResolver = matrixService.getViewResolver();
            for (int nesting = 1; nesting <= 12; nesting++) {
                for (int branching = 1; branching <= 10; branching++) {
                    matrixService.clearAllViewsAndIndices();
                    buildNestingBranchingViewTree(nesting, branching, (d, b) -> false, matrixService);
                    final String queryStr = buildNestingBranchingQuery(nesting, branching, false);

                    if (nesting > maxViewDepth) {
                        var e = expectThrows(VerificationException.class, () -> replaceViews(query(queryStr), matrixResolver));
                        assertThat(
                            "nesting=" + nesting + ", branching=" + branching,
                            e.getMessage(),
                            startsWith("The maximum allowed view depth of " + maxViewDepth + " has been exceeded")
                        );
                    } else {
                        LogicalPlan result = replaceViews(query(queryStr), matrixResolver);
                        assertThat(
                            "Compactable views should compact to a single UnresolvedRelation"
                                + " for nesting="
                                + nesting
                                + ", branching="
                                + branching,
                            result,
                            instanceOf(UnresolvedRelation.class)
                        );
                    }
                }
            }
        }
    }

    /**
     * Tests a 12x10 matrix with non-compactable views only on the diagonal (where depth == branch).
     * Wrapper views (branch 1 at depth &ge; 2) are always compactable, so the ViewResolver can flatten
     * nested BranchPlans through them when the flat width is within {@code max_branch_count}.
     * In that case the result is a single-level BranchPlan that accumulates one branch per diagonal
     * view, and nested FORK checks must pass. When flattening would exceed the cap, it is skipped and
     * the nested BranchPlans stay; resolution still succeeds. Nesting above the view-depth limit
     * fails independently of the flatten budget.
     */
    public void testDiagonalNonCompactableViewNestingBranchingMatrix() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        int maxViewDepth = ViewResolver.MAX_VIEW_DEPTH_SETTING.getDefault(Settings.EMPTY);
        try (var matrixService = matrixViewService()) {
            var matrixResolver = matrixService.getViewResolver();
            for (int nesting = 1; nesting <= 12; nesting++) {
                for (int branching = 1; branching <= 10; branching++) {
                    matrixService.clearAllViewsAndIndices();
                    buildNestingBranchingViewTree(nesting, branching, (d, b) -> d == b, matrixService);
                    final String queryStr = buildNestingBranchingQuery(nesting, branching, true);

                    if (nesting > maxViewDepth) {
                        var e = expectThrows(VerificationException.class, () -> replaceViews(query(queryStr), matrixResolver));
                        assertThat(
                            "nesting=" + nesting + ", branching=" + branching,
                            e.getMessage(),
                            startsWith("The maximum allowed view depth of " + maxViewDepth + " has been exceeded")
                        );
                    } else {
                        LogicalPlan result = replaceViews(query(queryStr), matrixResolver);
                        assertNotNull("Diagonal resolution should succeed for nesting=" + nesting + ", branching=" + branching, result);
                        // When flattening stays within max_branch_count, nesting is eliminated and no nested FORK errors occur.
                        // When flattening would exceed max_branch_count, it is skipped, keeping nested BranchPlans.
                        if (branching >= 2 && effectiveDiagonalBranches(nesting, branching) <= EsqlFlags.DEFAULTS.maxBranchCount()) {
                            Failures failures = new Failures();
                            Failures depFailures = new Failures();
                            LogicalVerifier.INSTANCE.checkPlanConsistency(result, failures, depFailures);
                            assertFalse(
                                "No nested FORK errors expected for nesting="
                                    + nesting
                                    + ", branching="
                                    + branching
                                    + " but got: "
                                    + failures,
                                failures.hasFailures()
                            );
                        }
                    }
                }
            }
        }
    }

    /**
     * Computes the effective FORK branch count for the diagonal non-compaction pattern.
     * Each diagonal view (depth == branch) becomes a non-compactable branch. Compactable views merge
     * into a single {@link UnresolvedRelation} entry. The total is: diagonal count from tree +
     * query-level diagonal + 1 ({@link UnresolvedRelation}).
     */
    private static int effectiveDiagonalBranches(int nesting, int branching) {
        int diagonal = Math.min(nesting, branching); // v_1_1, v_2_2, ..., v_min(N,B)_min(N,B)
        int queryDiagonal = (nesting + 1 <= branching) ? 1 : 0; // v_(N+1)_(N+1) if it exists
        return diagonal + queryDiagonal + 1; // +1 for the merged compactable UnresolvedRelation
    }

    /**
     * 12&times;10 matrix of nesting depth &times; branching width where <em>every</em> view is
     * non-compactable ({@code | LIMIT 1000} on each body). Unlike
     * {@link #testCompactableViewNestingBranchingMatrix} (all compactable, collapses to one
     * {@link UnresolvedRelation}) and {@link #testDiagonalNonCompactableViewNestingBranchingMatrix}
     * (LIMIT only on the diagonal, so wrappers flatten), nothing here can be merged, so nested
     * {@link BranchPlan}s remain.
     * <p>
     * The tree is built by {@link #buildNestingBranchingViewTree}; leaf count after resolution is
     * {@code nesting * (branching - 1) + 1} (one chain leaf plus {@code branching - 1} siblings at
     * each of the {@code nesting} levels, including the query).
     * <ul>
     *   <li>nesting &gt; max view depth (10): view depth exceeded error (takes priority)</li>
     *   <li>otherwise resolution succeeds; query-wide {@code max_branch_count} is checked on the
     *       resolved plan, and nesting &ge; 2 with branching &ge; 2 produces nested {@link BranchPlan}s</li>
     * </ul>
     */
    public void testNonCompactableViewNestingBranchingMatrix() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        int maxViewDepth = ViewResolver.MAX_VIEW_DEPTH_SETTING.getDefault(Settings.EMPTY);
        LogicalVerifier verifier = LogicalVerifier.INSTANCE;
        try (var matrixService = matrixViewService()) {
            var matrixResolver = matrixService.getViewResolver();
            for (int nesting = 1; nesting <= 12; nesting++) {
                for (int branching = 1; branching <= 10; branching++) {
                    matrixService.clearAllViewsAndIndices();
                    buildNestingBranchingViewTree(nesting, branching, (d, b) -> true, matrixService);
                    final String queryStr = buildNestingBranchingQuery(nesting, branching, true);

                    if (nesting > maxViewDepth) {
                        var e = expectThrows(VerificationException.class, () -> replaceViews(query(queryStr), matrixResolver));
                        assertThat(
                            "nesting=" + nesting + ", branching=" + branching,
                            e.getMessage(),
                            startsWith("The maximum allowed view depth of " + maxViewDepth + " has been exceeded")
                        );
                    } else {
                        LogicalPlan result = replaceViews(query(queryStr), matrixResolver);
                        assertNotNull(
                            "Non-compactable resolution should succeed for nesting=" + nesting + ", branching=" + branching,
                            result
                        );

                        // Validate max_branch_count limit
                        Failures maxBranchFailures = new Failures();
                        int maxBranchCount = QueryPragmas.MAX_BRANCH_COUNT.getDefault(Settings.EMPTY);
                        UnionAll.checkNestedSubqueryLimits(
                            result,
                            maxBranchCount,
                            Integer.MAX_VALUE,
                            "[max_branch_count] query pragma",
                            "[max_branch_level] query pragma",
                            maxBranchFailures
                        );

                        int expectedLeaves = nesting * (branching - 1) + 1;
                        if (expectedLeaves > maxBranchCount) {
                            assertTrue(
                                "Expected branch failures for nesting="
                                    + nesting
                                    + ", branching="
                                    + branching
                                    + " ("
                                    + expectedLeaves
                                    + " leaves)",
                                maxBranchFailures.hasFailures()
                            );
                            assertThat(
                                "nesting=" + nesting + ", branching=" + branching,
                                maxBranchFailures.failures().toString(),
                                containsString("exceeding the limit of " + maxBranchCount + " set by the [max_branch_count] query pragma")
                            );
                        } else {
                            assertFalse(
                                "No branch failures expected for nesting="
                                    + nesting
                                    + ", branching="
                                    + branching
                                    + " ("
                                    + expectedLeaves
                                    + " leaves)",
                                maxBranchFailures.hasFailures()
                            );
                        }

                        if (branching >= 2) {
                            Failures failures = new Failures();
                            Failures depFailures = new Failures();
                            verifier.checkPlanConsistency(result, failures, depFailures);
                            if (nesting >= 2) {
                                assertTrue(
                                    "Expected nested BranchPlan for nesting=" + nesting + ", branching=" + branching,
                                    containsNestedBranchPlan(result)
                                );
                                assertFalse(
                                    "No nested BranchPlan failures expected for nesting="
                                        + nesting
                                        + ", branching="
                                        + branching
                                        + ": "
                                        + failures,
                                    failures.hasFailures()
                                );
                            } else {
                                assertFalse(
                                    "No nested BranchPlan expected for nesting=" + nesting + ", branching=" + branching,
                                    containsNestedBranchPlan(result)
                                );
                                assertFalse(
                                    "No failures expected for nesting=" + nesting + ", branching=" + branching,
                                    failures.hasFailures()
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    /**
     * Builds a view tree for testing nesting and branching combinations.
     * <p>
     * All views follow the naming convention {@code v_<depth>_<branch>}, where depth 1 is the
     * deepest (leaf) level and depth N is the shallowest (closest to the query). Branch 1 at
     * each depth is the "chain" view that references the level below; branches 2..B are leaf views.
     * <p>
     * Structure for (nesting=N, branching=B):
     * <ul>
     *   <li>Depth 1: B leaf views {@code v_1_1..v_1_B}, each referencing a unique index</li>
     *   <li>Depth k (k &ge; 2): leaf views {@code v_k_2..v_k_B} + wrapper {@code v_k_1} referencing
     *       {@code v_(k-1)_1} plus those leaves</li>
     *   <li>Query level (N &ge; 2): {@code v_(N+1)_2..v_(N+1)_B} extra leaf views so the query has B branches</li>
     * </ul>
     * Every level including the query has B total view references, ensuring B FORK branches at every level
     * when non-compactable.
     * <p>
     * The {@code blocksCompaction} predicate controls which views get {@code | LIMIT 1000} appended,
     * receiving (depth, branch) for each view. Views where the predicate returns true become non-compactable.
     */
    private void buildNestingBranchingViewTree(
        int nesting,
        int branching,
        BiPredicate<Integer, Integer> blocksCompaction,
        InMemoryViewService service
    ) {
        // Depth 1: leaf views referencing unique indices
        for (int j = 1; j <= branching; j++) {
            String idx = "idx_1_" + j;
            service.addIndex(projectId, idx);
            addView("v_1_" + j, "FROM " + idx + viewSuffix(blocksCompaction, 1, j), service);
        }

        // Depths 2 through N: leaf views v_k_2..v_k_B + wrapper v_k_1 referencing v_(k-1)_1 and the new leaves
        for (int k = 2; k <= nesting; k++) {
            for (int j = 2; j <= branching; j++) {
                String idx = "idx_" + k + "_" + j;
                service.addIndex(projectId, idx);
                addView("v_" + k + "_" + j, "FROM " + idx + viewSuffix(blocksCompaction, k, j), service);
            }
            StringBuilder sb = new StringBuilder("FROM v_").append(k - 1).append("_1");
            for (int j = 2; j <= branching; j++) {
                sb.append(", v_").append(k).append("_").append(j);
            }
            addView("v_" + k + "_1", sb + viewSuffix(blocksCompaction, k, 1), service);
        }

        if (nesting < 2) {
            return;
        }

        // Query-level leaf views (depth N+1) so the top-level query also has B branches
        int qDepth = nesting + 1;
        for (int j = 2; j <= branching; j++) {
            String idx = "idx_" + qDepth + "_" + j;
            service.addIndex(projectId, idx);
            addView("v_" + qDepth + "_" + j, "FROM " + idx + viewSuffix(blocksCompaction, qDepth, j), service);
        }
    }

    private static String viewSuffix(BiPredicate<Integer, Integer> blocksCompaction, int depth, int branch) {
        return blocksCompaction.test(depth, branch) ? " | LIMIT 1000" : "";
    }

    /**
     * Builds the query string for the nesting/branching matrix test.
     * For nesting=1, queries all depth-1 views directly.
     * For nesting &ge; 2, queries the top wrapper {@code v_N_1} plus leaf views {@code v_(N+1)_2..v_(N+1)_B},
     * ensuring B branches at the query level too.
     * When {@code withLimit} is true, appends {@code | LIMIT 1000} to mirror real ES|QL behaviour
     * (which always adds an implicit limit).
     */
    private String buildNestingBranchingQuery(int nesting, int branching, boolean withLimit) {
        String suffix = withLimit ? " | LIMIT 1000" : "";
        if (nesting == 1) {
            StringBuilder sb = new StringBuilder("FROM ");
            for (int j = 1; j <= branching; j++) {
                if (j > 1) sb.append(", ");
                sb.append("v_1_").append(j);
            }
            return sb + suffix;
        }
        StringBuilder sb = new StringBuilder("FROM v_").append(nesting).append("_1");
        int qDepth = nesting + 1;
        for (int j = 2; j <= branching; j++) {
            sb.append(", v_").append(qDepth).append("_").append(j);
        }
        return sb + suffix;
    }

    /**
     * Checks whether the plan contains nested {@link BranchPlan} nodes,
     * i.e., a BranchPlan whose subtree contains another BranchPlan.
     */
    private static boolean containsNestedBranchPlan(LogicalPlan plan) {
        boolean[] found = { false };
        plan.forEachDown(BranchPlan.class, outer -> {
            if (found[0]) return;
            for (LogicalPlan child : outer.children()) {
                child.forEachDown(BranchPlan.class, inner -> found[0] = true);
            }
        });
        return found[0];
    }

    /**
     * Creates a view service with increased max views count for the nesting/branching matrix tests.
     */
    private InMemoryViewService matrixViewService() {
        return viewService.withSettings(Settings.builder().put(ViewService.MAX_VIEWS_COUNT_SETTING.getKey(), 200).build());
    }

    /**
     * Walk the plan tree and collect the {@code viewName} of every {@link ViewShadowRelation}.
     * Used by uncompacted-shape tests that want to assert which CPS shadows the resolver emitted
     * without depending on their precise structural position.
     */
    private static List<String> collectShadowNames(LogicalPlan plan) {
        List<String> names = new ArrayList<>();
        plan.forEachDown(ViewShadowRelation.class, sh -> names.add(sh.viewName()));
        return names;
    }

    /**
     * Walk the plan tree and collect each {@link ViewShadowRelation}'s applicable exclusions,
     * keyed by view name.
     */
    private static Map<String, ViewShadowRelation> collectViewShadowRelations(LogicalPlan plan) {
        Map<String, ViewShadowRelation> vsrs = new LinkedHashMap<>();
        plan.forEachDown(ViewShadowRelation.class, vsr -> vsrs.put(vsr.viewName(), vsr));
        return vsrs;
    }

    private static void assertNoPlanConsistencyFailures(LogicalPlan plan, String context) {
        Failures failures = new Failures();
        Failures depFailures = new Failures();
        LogicalVerifier.INSTANCE.checkPlanConsistency(plan, failures, depFailures);
        assertFalse("Plan consistency failures for " + context + ": " + failures, failures.hasFailures());
    }

    // -------------------------------------------------------------------------------------------
    // Uncompacted ViewResolver output contract tests.
    //
    // These assert on the raw output of ViewResolver.replaceViews(), before {@link ViewCompaction}
    // runs. They lock in the new ViewResolver contract so the upcoming CPS work
    // can rely on a known, stable nested shape per resolution level. The bulk
    // of this file's coverage is on the post-compaction shape (what users observe via
    // {@link #replaceViews(LogicalPlan)}).
    // -------------------------------------------------------------------------------------------

    /**
     * Single-view query: the resolver returns a {@link BranchPlan} with the view's resolved body
     * alongside its CPS shadow. The strip in {@link ViewCompaction} drops the shadow before
     * downstream consumers see it; a later change will replace the strip with a real
     * lenient-resolution rule.
     */
    public void testUncompactedSingleView() {
        addView("v", "FROM emp");
        LogicalPlan resolved = replaceViewsWithoutCompaction(query("FROM v"));
        assertThat(resolved, instanceOf(BranchPlan.class));
        BranchPlan vua = (BranchPlan) resolved;
        assertThat(vua.namedSubqueries().keySet(), containsInAnyOrder("v", "v#shadow"));
        assertThat(vua.namedSubqueries().get("v"), instanceOf(UnresolvedRelation.class));
        assertThat(vua.namedSubqueries().get("v#shadow"), instanceOf(ViewShadowRelation.class));
        assertThat(((ViewShadowRelation) vua.namedSubqueries().get("v#shadow")).viewName(), equalTo("v"));
        assertThat(
            ((ViewShadowRelation) vua.namedSubqueries().get("v#shadow")).linkedIndexPattern().pattern().indexPattern(),
            equalTo("v")
        );
    }

    /**
     * Two-view query: per-level merge in {@code buildPlanFromBranches} collapses the two strict
     * UnresolvedRelations into one merged entry; both views still get their own
     * {@link ViewShadowRelation} sibling.
     */
    public void testUncompactedTwoSiblingViews() {
        addView("v_a", "FROM emp1");
        addView("v_b", "FROM emp2");
        LogicalPlan resolved = replaceViewsWithoutCompaction(query("FROM v_a, v_b"));
        assertThat(resolved, instanceOf(BranchPlan.class));
        BranchPlan vua = (BranchPlan) resolved;
        // Strict siblings collapsed into one bare UnresolvedRelation by the per-level merge.
        long strictCount = vua.namedSubqueries().values().stream().filter(p -> p instanceof UnresolvedRelation).count();
        assertThat("expected exactly one merged strict UR in: " + vua.namedSubqueries(), strictCount, equalTo(1L));
        // Both views have their own shadow.
        assertThat(vua.namedSubqueries().keySet(), hasItems("v_a#shadow", "v_b#shadow"));
    }

    /**
     * Nested views: every level emits its own {@link ViewShadowRelation} alongside the strict
     * resolution. The outer level wraps the inner level as a {@link ViewSubquery} since the
     * inner's plan is no longer a bare {@link UnresolvedRelation} once a shadow sibling is
     * attached.
     */
    public void testUncompactedNestedViews() {
        addView("inner", "FROM emp1, emp2");
        addView("outer", "FROM inner");
        LogicalPlan resolved = replaceViewsWithoutCompaction(query("FROM outer"));
        assertThat(resolved, instanceOf(BranchPlan.class));
        BranchPlan outerVua = (BranchPlan) resolved;
        assertThat(outerVua.namedSubqueries().keySet(), hasItems("outer", "outer#shadow"));
        // Inner level should also surface its own shadow inside the outer's ViewSubquery wrapper.
        assertThat(
            "outer-level plan tree should contain shadows for both 'outer' and 'inner'",
            collectShadowNames(resolved),
            containsInAnyOrder("outer", "inner")
        );
    }

    /**
     * View body containing an exclusion is wrapped in a {@link ViewSubquery} by the resolver to
     * defeat sibling-merge — this is the scoping mechanism that prevents the exclusion from
     * leaking onto sibling {@link UnresolvedRelation}s. {@link ViewCompaction} unwraps the
     * ViewSubquery only at the very end (after all merging passes have decided to leave it alone).
     */
    public void testUncompactedViewBodyWithExclusionStaysWrapped() {
        addIndex("idx-a1");
        addIndex("idx-a2");
        addIndex("idx-b1");
        addIndex("idx-b2");
        addView("data-view", "FROM idx-b*,-*2");
        // The outer query has two sibling UnresolvedRelations. The view body's exclusion-bearing
        // UnresolvedRelation must stay scoped — represented as a ViewSubquery in the uncompacted output.
        LogicalPlan resolved = replaceViewsWithoutCompaction(query("FROM idx-a*, data-view"));
        assertThat(resolved, instanceOf(BranchPlan.class));
        BranchPlan vua = (BranchPlan) resolved;
        // One entry is the bare outer UnresolvedRelation; another is the data-view body wrapped in
        // a ViewSubquery; another is the data-view shadow.
        assertThat(
            "Expected one entry to be a ViewSubquery wrapping the exclusion-bearing view body. Found: " + vua.namedSubqueries(),
            vua.namedSubqueries().values().stream().anyMatch(p -> p instanceof ViewSubquery),
            equalTo(true)
        );
        assertThat(collectShadowNames(resolved), contains("data-view"));
    }

    /**
     * Non-CPS wildcard-matched siblings of the same view body shape are merged at the resolver
     * level (per the per-level merge), then collapse to a single {@link UnresolvedRelation}. The
     * order in the merged pattern follows the order returned by the view metadata service, which
     * is not guaranteed to be alphabetical — we just check the final set of patterns matches.
     * <p>
     * Under CPS this collapse does not happen — the wildcard is preserved as a CPS lookup pattern
     * alongside the per-view strict resolutions and shadows. See
     * {@link #testUncompactedWildcardMatchedSiblingsMergeCps} for the CPS shape.
     */
    public void testUncompactedWildcardMatchedSiblingsMerge() {
        addView("v_a", "FROM emp1");
        addView("v_b", "FROM emp2");
        LogicalPlan resolved = replaceViewsWithoutCompactionNonCps(query("FROM v_*"));
        // Non-CPS: the wildcard fully resolves into the matched view bodies; per-level merge folds
        // both bare-UR view bodies into one merged UR. Since no request filter is present,
        // viewBranchKeys is empty and the single-entry plan collapses to the merged UR directly
        // (consistent with the pre-filter behavior).
        assertThat(resolved, instanceOf(UnresolvedRelation.class));
        UnresolvedRelation strict = (UnresolvedRelation) resolved;
        assertThat(List.of(strict.indexPattern().indexPattern().split(",")), containsInAnyOrder("emp1", "emp2"));
        assertThat(collectShadowNames(resolved), empty());
    }

    /**
     * CPS variant of {@link #testUncompactedWildcardMatchedSiblingsMerge}: the wildcard pattern
     * is preserved as a strict {@link UnresolvedRelation} for the CPS lookup against linked
     * projects, alongside per-view strict resolutions and a {@link ViewShadowRelation} sibling
     * per matched view.
     */
    public void testUncompactedWildcardMatchedSiblingsMergeCps() {
        addView("v_a", "FROM emp1");
        addView("v_b", "FROM emp2");
        LogicalPlan resolved = replaceViewsWithoutCompaction(query("FROM v_*"));
        // in cps resolved pattern should contain coalesced views patterns (emp1 and emp2)
        // as well as v_* pattern in case it could be resolved on linked projects
        assertThat(resolved, instanceOf(UnresolvedRelation.class));
        UnresolvedRelation strict = (UnresolvedRelation) resolved;
        assertThat(List.of(strict.indexPattern().indexPattern().split(",")), containsInAnyOrder("emp1", "emp2", "v_*"));
        assertThat(collectShadowNames(resolved), empty());
    }

    /**
     * Subquery inside a view body produces a nested {@link BranchPlan}/{@link UnionAll} structure that the
     * resolver does <em>not</em> flatten — that's the analyzer's job. This verifies the nested
     * structure survives the resolver, which is the property #543's lenient-call work depends on.
     * The outer view body shows up as a {@link ViewSubquery} wrapping a {@link UnionAll}, since
     * the user-written subquery prevents collapsing to a bare {@link UnresolvedRelation}.
     */
    public void testUncompactedSubqueryInViewBodyKeepsNestedStructure() {
        assumeTrue("Requires views with branching support", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        addView("inner_a", "FROM emp1");
        addView("inner_b", "FROM emp2 | WHERE emp.age > 30");
        addView("outer", "FROM inner_a, (FROM inner_b)");
        LogicalPlan resolved = replaceViewsWithoutCompaction(query("FROM outer"));
        // Now there's an outer BranchPlan containing the resolved 'outer' view body alongside its
        // shadow. The view body itself still carries the user-written subquery as a nested
        // UnionAll/BranchPlan.
        assertThat(resolved, instanceOf(BranchPlan.class));
        BranchPlan vua = (BranchPlan) resolved;
        assertThat(vua.namedSubqueries().keySet(), hasItems("outer", "outer#shadow"));
        // Shadows should be present for outer plus the inner views referenced through the body.
        assertThat(collectShadowNames(resolved), hasItems("outer", "inner_a", "inner_b"));
    }

    /**
     * Per-shadow exclusion lists carry the position-aware exclusions from each view's referencing
    * UnresolvedRelation. Reproduces the example from where {@code v1}'s body
     * has {@code FROM v2,metrics*,-*2025} so the {@code v2} shadow gets {@code [-*2025]}.
     */
    public void testViewShadowRelationCarriesPositionAwareExclusions() {
        addIndex("logs-001");
        addIndex("metrics-001");
        addView("v2", "FROM logs*,-*2026");
        addView("v1", "FROM v2,metrics*,-*2025");
        addView("v0", "FROM v1");

        LogicalPlan resolved = replaceViewsWithoutCompaction(query("FROM v0"));
        Map<String, ViewShadowRelation> vsrs = collectViewShadowRelations(resolved);

        // v0 referenced from outer "FROM v0" — no later exclusions.
        assertThat(vsrs.get("v0").linkedIndexPattern().pattern().indexPattern(), equalTo("v0"));
        // v1 referenced from v0's body "FROM v1" — no later exclusions.
        assertThat(vsrs.get("v1").linkedIndexPattern().pattern().indexPattern(), equalTo("v1"));
        // v2 referenced from v1's body "FROM v2,metrics*,-*2025" — -*2025 follows v2 → applies.
        assertThat(vsrs.get("v2").linkedIndexPattern().pattern().indexPattern(), equalTo("v2,-*2025"));
    }

    /**
     * An exclusion that only follows some views applies only to those views. Reproduces the
     * {@code FROM v_a,-staleA-*,v_b,-staleB-*} case: v_a sees both exclusions; v_b sees only the
     * one that comes after it.
     */
    public void testViewShadowRelationExclusionsRespectPosition() {
        addView("v_a", "FROM emp");
        addView("v_b", "FROM emp");
        LogicalPlan resolved = replaceViewsWithoutCompaction(query("FROM v_a,-staleA-*,v_b,-staleB-*"));
        Map<String, ViewShadowRelation> vsrs = collectViewShadowRelations(resolved);
        assertThat(vsrs.get("v_a").linkedIndexPattern().pattern().indexPattern(), equalTo("v_a,-staleA-*,-staleB-*"));
        assertThat(vsrs.get("v_b").linkedIndexPattern().pattern().indexPattern(), equalTo("v_b,-staleB-*"));
    }

    /**
     * Cluster-prefixed exclusions ({@code cluster:-name}, {@code *:-name}) and cluster-level
     * exclusions ({@code -cluster:*}) must travel with the shadow's exclusions list, just like
     * the bare {@code -name} form. Reproduces a serverless integration scenario:
     * {@code FROM my-data, my_linked_project:-my-data} where {@code my-data} is a local view
     * and a remote index on {@code my_linked_project} — the cluster-scoped exclusion has to reach
     * the lenient field-caps target as {@code my-data,my_linked_project:-my-data}, otherwise the
     * lenient lookup matches the remote index and the shadow erroneously resolves to a remote
     * {@code EsRelation}.
     */
    public void testViewShadowRelationCarriesClusterPrefixedExclusions() {
        addView("my-data", "FROM source-index");
        addView("v_a", "FROM emp");
        addView("v_b", "FROM emp");

        // Cluster-prefixed exclusion (cluster:-name): attaches to shadows positioned before it.
        LogicalPlan resolved = replaceViewsWithoutCompaction(query("FROM my-data,my_linked_project:-my-data"));
        Map<String, ViewShadowRelation> vsrs = collectViewShadowRelations(resolved);
        assertThat(vsrs.get("my-data").linkedIndexPattern().pattern().indexPattern(), equalTo("my-data,my_linked_project:-my-data"));

        // *:-name form (exclusion across all remotes): same handling.
        resolved = replaceViewsWithoutCompaction(query("FROM v_a,*:-stale,v_b"));
        vsrs = collectViewShadowRelations(resolved);
        assertThat(vsrs.get("v_a").linkedIndexPattern().pattern().indexPattern(), equalTo("v_a,*:-stale"));
        assertThat(vsrs.get("v_b").linkedIndexPattern().pattern().indexPattern(), equalTo("v_b"));

        // Cluster-level exclusion (-cluster:*): also propagates.
        resolved = replaceViewsWithoutCompaction(query("FROM v_a,-stale_cluster:*,v_b"));
        vsrs = collectViewShadowRelations(resolved);
        assertThat(vsrs.get("v_a").linkedIndexPattern().pattern().indexPattern(), equalTo("v_a,-stale_cluster:*"));
        assertThat(vsrs.get("v_b").linkedIndexPattern().pattern().indexPattern(), equalTo("v_b"));
    }

    // -------------------------------------------------------------------------------------------
    // Staged transformation tests.
    //
    // The pipeline runs three observable phases:
    // 1. View resolution (ViewResolver.replaceViews) — produces a tree with ViewShadowRelation
    // siblings inside per-level BranchPlans.
    // 2. ViewCompaction.preIndexResolution — runs from EsqlSession before PreAnalyzer. Just reshapes
    // user-written Subquery/UnionAll into BranchPlan where appropriate. Shadows survive.
    // 3. ViewCompaction.postIndexResolution — runs as an analyzer rule after ResolveTable. Strips
    // shadows, re-runs the rewrite (strip can collapse a single-shadow BranchPlan to a
    // sole ViewSubquery, exposing structure rewrite needs), flattens nested BranchPlans,
    // unwraps remaining ViewSubquery wrappers.
    //
    // These tests assert on the tree after each phase to lock in the contract between phases —
    // critical for the CPS index resolution which needs the strict/lenient pairing intact at the
    // analyzer-rule boundary.
    // -------------------------------------------------------------------------------------------

    /**
     * CPS variant: view referenced from inside a user-written {@code (FROM v)} subquery. The
     * interesting case is that {@link ViewCompaction#postIndexResolution} has to re-run
     * {@code rewriteUnionAllsWithViewSubqueries} <em>after</em> the strip — the strip collapses
     * {@code BranchPlan[ViewSubquery, ViewShadowRelation]} to its sole {@link ViewSubquery}
     * child, which is what the rewrite needs to see in order to unwrap the surrounding
     * {@link Subquery} and convert the outer {@link UnionAll} to {@link BranchPlan}. Compare
     * with {@link #testStagedSimpleViewInSubqueryNonCps} where the rewrite chain runs in
     * preIndexResolution because no shadow-bearing BranchPlan gets in the way.
     */
    public void testStagedSimpleViewInSubqueryCps() {
        addView("my_view", "FROM emp | WHERE emp.age > 30");

        // Stage 1: view resolution only. The Subquery wraps a BranchPlan because the inner
        // resolution path emits the (ViewSubquery, ViewShadowRelation) pair as a per-level VUA.
        LogicalPlan resolved = replaceViewsWithoutCompaction(query("FROM emp2, (FROM my_view)"));
        assertThat(resolved, instanceOf(UnionAll.class));
        assertThat(resolved, not(instanceOf(BranchPlan.class)));
        assertThat(collectShadowNames(resolved), contains("my_view"));
        Subquery innerSubquery = resolved.children()
            .stream()
            .filter(c -> c instanceof Subquery)
            .map(c -> (Subquery) c)
            .findFirst()
            .orElseThrow();
        assertThat(innerSubquery.child(), instanceOf(BranchPlan.class));

        // Stage 2: preIndexResolution. The rewrite now handles Subquery(BranchPlan) → BranchPlan,
        // and then inlines the BranchPlan's entries into the parent UnionAll (converting it to a
        // BranchPlan). The shadow is preserved in the inlined entries.
        LogicalPlan preIndicesResolved = ViewCompaction.preIndexResolution(resolved);
        assertThat(preIndicesResolved, instanceOf(BranchPlan.class));
        assertThat(collectShadowNames(preIndicesResolved), contains("my_view"));

        // Stage 3: postIndexResolution. Strip removes the shadow; the remaining view body and the
        // sibling UR are left as two entries in the BranchPlan. The ViewSubquery wrapper around
        // the view body is unwrapped, leaving the bare view body alongside the sibling.
        LogicalPlan postIndicesResolved = ViewCompaction.postIndexResolution(preIndicesResolved, false);
        assertThat(postIndicesResolved, instanceOf(BranchPlan.class));
        assertThat(collectShadowNames(postIndicesResolved), empty());
        assertThat(
            postIndicesResolved.children(),
            containsInAnyOrder(matchesPlan(query("FROM emp | WHERE emp.age > 30")), matchesPlan(query("FROM emp2")))
        );
    }

    /**
     * Non-CPS variant: same query as {@link #testStagedSimpleViewInSubqueryCps}, but with shadows
     * disabled. Without a shadow sibling the inner resolution returns the resolved view body
     * wrapped in a single {@link ViewSubquery} (no enclosing BranchPlan) under the user-written
     * {@link Subquery}, so preIndexResolution's rewrite chain immediately unwraps
     * {@code Subquery(ViewSubquery)} and converts the outer UnionAll to BranchPlan.
     * postIndexResolution then has nothing left to do.
     */
    public void testStagedSimpleViewInSubqueryNonCps() {
        addView("my_view", "FROM emp | WHERE emp.age > 30");

        // Stage 1: view resolution only. No CPS, no shadow. Without a shadow sibling forcing a
        // per-level BranchPlan, the inner branch resolves to the view body wrapped in a
        // ViewSubquery, still under the user-written Subquery: compaction, not resolution, unwraps it.
        // The outer UnionAll's children are now [UR, Subquery(ViewSubquery)].
        LogicalPlan resolved = replaceViewsWithoutCompactionNonCps(query("FROM emp2, (FROM my_view)"));
        assertThat(resolved, instanceOf(UnionAll.class));
        assertThat(resolved, not(instanceOf(BranchPlan.class)));
        assertThat(collectShadowNames(resolved), empty());
        // ViewSubquery extends Subquery, so filter narrowly: bare-Subquery only.
        List<LogicalPlan> bareSubqueries = resolved.children()
            .stream()
            .filter(c -> c instanceof Subquery && (c instanceof ViewSubquery) == false)
            .toList();
        assertThat("Expected the user-written Subquery wrapper to survive resolution", bareSubqueries.size(), equalTo(1));
        assertThat(as(bareSubqueries.getFirst(), Subquery.class).child(), instanceOf(ViewSubquery.class));

        // Stage 2: preIndexResolution. The outer UnionAll has a ViewSubquery child, so the rewrite
        // converts it to BranchPlan. This is more compaction than the CPS variant achieves at
        // this stage: there, the inner level is a shadow-bearing BranchPlan wrapped in a Subquery,
        // which the rewrite cannot collapse until postIndexResolution strips the shadow.
        LogicalPlan preIndicesResolved = ViewCompaction.preIndexResolution(resolved);
        assertThat(preIndicesResolved, instanceOf(BranchPlan.class));
        assertThat(collectShadowNames(preIndicesResolved), empty());

        // Stage 3: postIndexResolution. Strip is a no-op (no shadows). The final ViewSubquery
        // unwrap leaves a clean BranchPlan over the resolved bodies.
        LogicalPlan postIndicesResolved = ViewCompaction.postIndexResolution(preIndicesResolved, false);
        assertThat(postIndicesResolved, instanceOf(BranchPlan.class));
        assertThat(collectShadowNames(postIndicesResolved), empty());
        assertThat(
            postIndicesResolved.children(),
            containsInAnyOrder(matchesPlan(query("FROM emp | WHERE emp.age > 30")), matchesPlan(query("FROM emp2")))
        );
    }

    /**
     * CPS variant: two sibling views {@code FROM v_a, v_b}. The per-level merge inside
     * {@code ViewResolver.buildPlanFromBranches} collapses the two strict UnresolvedRelations
     * into one merged entry, but each view still gets its own {@link ViewShadowRelation} sibling.
     * Tracking those shadows from view resolution through
     * {@link ViewCompaction#postIndexResolution} is what proves the strict/lenient pairing
     * survives intact at the analyzer-rule boundary — the CPS lenient-FC rule will read those
     * shadows there.
     */
    public void testStagedTwoSiblingViewsCps() {
        addView("v_a", "FROM emp1");
        addView("v_b", "FROM emp2");

        // Stage 1: view resolution only. Per-level merge folds the two strict URs into one,
        // shadows attached as siblings.
        LogicalPlan resolved = replaceViewsWithoutCompaction(query("FROM v_a, v_b"));
        assertThat(resolved, instanceOf(BranchPlan.class));
        BranchPlan resolvedVua = (BranchPlan) resolved;
        long strictCount = resolvedVua.namedSubqueries().values().stream().filter(p -> p instanceof UnresolvedRelation).count();
        assertThat("expected one merged strict UR", strictCount, equalTo(1L));
        assertThat(collectShadowNames(resolved), containsInAnyOrder("v_a", "v_b"));

        // Stage 2: preIndexResolution is the rewrite step. Already a BranchPlan, so no-op.
        LogicalPlan preIndicesResolved = ViewCompaction.preIndexResolution(resolved);
        assertThat(preIndicesResolved, instanceOf(BranchPlan.class));
        assertThat(collectShadowNames(preIndicesResolved), containsInAnyOrder("v_a", "v_b"));

        // Stage 3: postIndexResolution strips both shadows; the merged strict UR is the sole survivor.
        LogicalPlan postIndicesResolved = ViewCompaction.postIndexResolution(preIndicesResolved, false);
        assertThat(collectShadowNames(postIndicesResolved), empty());
        assertThat(postIndicesResolved, matchesPlan(query("FROM emp1,emp2")));
    }

    /**
     * Non-CPS variant: same query as {@link #testStagedTwoSiblingViewsCps}. Without shadows the
     * resolver doesn't need a {@link BranchPlan} at this level at all — the per-level merge
     * collapses the two view bodies to a single bare {@link UnresolvedRelation}, which is
     * returned directly. Both compaction phases then have nothing to do.
     */
    public void testStagedTwoSiblingViewsNonCps() {
        addView("v_a", "FROM emp1");
        addView("v_b", "FROM emp2");

        // Stage 1: view resolution only. With no shadows to keep alongside, the resolver collapses
        // the merged UR all the way down to a bare UnresolvedRelation rather than wrapping it in
        // a BranchPlan.
        LogicalPlan resolved = replaceViewsWithoutCompactionNonCps(query("FROM v_a, v_b"));
        assertThat(resolved, instanceOf(UnresolvedRelation.class));
        assertThat(collectShadowNames(resolved), empty());
        assertThat(((UnresolvedRelation) resolved).indexPattern().indexPattern(), equalTo("emp1,emp2"));

        // Stage 2 + 3: both compaction phases see only a bare UR — nothing to compact.
        LogicalPlan preIndicesResolved = ViewCompaction.preIndexResolution(resolved);
        assertThat(preIndicesResolved, sameInstance(resolved));
        LogicalPlan postIndicesResolved = ViewCompaction.postIndexResolution(preIndicesResolved, false);
        assertThat(postIndicesResolved, sameInstance(preIndicesResolved));
        assertThat(postIndicesResolved, matchesPlan(query("FROM emp1,emp2")));
    }

    /**
     * CPS variant: nested non-compactable views. The inner view's body has a {@code | LIMIT} so
     * it cannot be folded into a sibling UnresolvedRelation — the resolver keeps the inner level
     * as a {@link ViewSubquery}-wrapped {@link BranchPlan}. Each level emits its own shadow,
     * so the tree carries shadows for both inner and outer at the time it reaches PreAnalyzer.
     * postIndexResolution strips both and then flattens the nested {@link BranchPlan} structure
     * into a single level (sibling resolutions stay separate, no merging).
     */
    public void testStagedNestedNonCompactableViewsCps() {
        addView("inner_v", "FROM emp1 | LIMIT 100");
        addView("outer_v", "FROM inner_v, emp2 | LIMIT 200");

        // Stage 1: view resolution. Outer BranchPlan wraps a ViewSubquery whose body contains
        // an inner BranchPlan (carrying inner_v's shadow). The outer level has its own shadow.
        LogicalPlan resolved = replaceViewsWithoutCompaction(query("FROM outer_v"));
        assertThat(resolved, instanceOf(BranchPlan.class));
        assertThat(collectShadowNames(resolved), containsInAnyOrder("inner_v", "outer_v"));

        // Stage 2: preIndexResolution is a no-op (already a BranchPlan, no plain Subquery
        // wrapping a ViewSubquery to unwrap). Shadows still present at both levels.
        LogicalPlan preIndicesResolved = ViewCompaction.preIndexResolution(resolved);
        assertThat(preIndicesResolved, instanceOf(BranchPlan.class));
        assertThat(collectShadowNames(preIndicesResolved), containsInAnyOrder("inner_v", "outer_v"));

        // Stage 3: postIndexResolution strips both shadows and flattens the nested structure. The
        // non-compactable Limits prevent UR-merging, so we end up with a single BranchPlan
        // whose children are the resolved view bodies.
        LogicalPlan postIndicesResolved = ViewCompaction.postIndexResolution(preIndicesResolved, false);
        assertThat(collectShadowNames(postIndicesResolved), empty());
        assertFalse(
            "Expected no nested BranchPlan after postIndexResolution, got: " + postIndicesResolved,
            containsNestedBranchPlan(postIndicesResolved)
        );
    }

    /**
     * Non-CPS variant of {@link #testStagedNestedNonCompactableViewsCps}: with no shadows to keep
     * alongside, the resolver still produces a nested {@link BranchPlan} (the {@code | LIMIT}
     * prevents UR-merging across levels), but the structure is leaner — for {@code FROM outer_v}
     * with a single view ref, the result is the resolved outer_v body wrapped in a ViewSubquery,
     * containing a single inner BranchPlan. postIndexResolution flattens the nested
     * BranchPlan just like in the CPS case, leaving a single-level BranchPlan.
     */
    public void testStagedNestedNonCompactableViewsNonCps() {
        addView("inner_v", "FROM emp1 | LIMIT 100");
        addView("outer_v", "FROM inner_v, emp2 | LIMIT 200");

        // Stage 1: view resolution. With a single outer view ref and no shadow, the resolver
        // returns the resolved view body directly — wrapped in a ViewSubquery (because the body
        // has a Limit, so it's not a bare UnresolvedRelation).
        LogicalPlan resolved = replaceViewsWithoutCompactionNonCps(query("FROM outer_v"));
        assertThat(resolved, instanceOf(ViewSubquery.class));
        assertThat(collectShadowNames(resolved), empty());
        assertTrue(
            "Expected a nested BranchPlan inside the resolved outer body before compaction",
            containsNestedBranchPlan(resolved) || hasBranchPlanUnderUnary(resolved)
        );

        // Stage 2: preIndexResolution is a no-op here — there's no plain UnionAll-with-ViewSubquery
        // to convert; the structure is already shadow-free, just nested.
        LogicalPlan preIndicesResolved = ViewCompaction.preIndexResolution(resolved);
        assertThat(collectShadowNames(preIndicesResolved), empty());

        // Stage 3: postIndexResolution unwraps the outer ViewSubquery and flattens the nested
        // BranchPlan. Strip is a no-op (no shadows). Final plan has no nested BranchPlans.
        LogicalPlan postIndicesResolved = ViewCompaction.postIndexResolution(preIndicesResolved, false);
        assertThat(collectShadowNames(postIndicesResolved), empty());
        assertFalse(
            "Expected no nested BranchPlan after postIndexResolution, got: " + postIndicesResolved,
            containsNestedBranchPlan(postIndicesResolved)
        );
    }

    private static boolean hasBranchPlanUnderUnary(LogicalPlan plan) {
        boolean[] found = { false };
        plan.forEachDown(BranchPlan.class, vua -> found[0] = true);
        return found[0];
    }

    /**
     * Replace views and apply the compaction step that the analyzer runs in production. Most of
     * this file's assertions are on the compacted shape, since that's what users observe; tests
     * that need to assert on the raw uncompacted resolver output should use
     * {@link #replaceViewsWithoutCompaction(LogicalPlan)}.
     */
    private LogicalPlan replaceViews(LogicalPlan plan) {
        return replaceViews(plan, viewResolver);
    }

    private LogicalPlan replaceViews(LogicalPlan plan, ViewResolver resolver) {
        return COMPACTION.apply(replaceViewsWithoutCompaction(plan, resolver));
    }

    private LogicalPlan replaceViewsWithMaxPlanNodesCount(LogicalPlan plan, int maxPlanNodesCount) {
        var result = resolve(
            listener -> viewResolver.replaceViews(
                plan,
                null,
                true,
                false,
                this::parse,
                ViewBoundaryPreservation.NONE,
                maxPlanNodesCount,
                PlanSize.CLUSTER_SETTING_SOURCE,
                listener
            )
        );
        return COMPACTION.apply(result.plan());
    }

    private LogicalPlan replaceViews(LogicalPlan plan, boolean wildcardsMatchViews) {
        return replaceViews(plan, wildcardsMatchViews, false);
    }

    private LogicalPlan replaceViews(LogicalPlan plan, boolean wildcardsMatchViews, boolean wildcardsMatchDatasets) {
        var result = resolve(
            listener -> viewResolver.replaceViews(
                plan,
                null,
                wildcardsMatchViews,
                wildcardsMatchDatasets,
                this::parse,
                ViewBoundaryPreservation.NONE,
                listener
            )
        );
        return COMPACTION.apply(result.plan());
    }

    private Map<String, String> viewsNamedIn(String... patterns) {
        PlainActionFuture<Map<String, String>> future = new PlainActionFuture<>();
        viewResolver.viewsNamedIn(patterns, null, future);
        return future.actionGet();
    }

    /**
     * Runs {@code resolution} and returns its result. {@link InMemoryViewResolver} completes view lookups on a SEARCH thread, so
     * the warnings the resolver adds before completing land in that thread's context; they are moved to the test thread, where
     * {@link #assertWarnings} and the end-of-test check read them.
     */
    private ViewResolver.ViewResolutionResult resolve(Consumer<ActionListener<ViewResolver.ViewResolutionResult>> resolution) {
        PlainActionFuture<Tuple<ViewResolver.ViewResolutionResult, List<String>>> future = new PlainActionFuture<>();
        resolution.accept(future.map(result -> {
            List<String> warnings = threadContext.getResponseHeaders().getOrDefault("Warning", List.of());
            threadContext.stashContext();
            return Tuple.tuple(result, warnings);
        }));
        var resolved = future.actionGet();
        resolved.v2().forEach(warning -> threadContext.addResponseHeader("Warning", warning));
        return resolved.v1();
    }

    /**
     * Run view resolution under CPS so {@link ViewShadowRelation} siblings are emitted alongside
     * the strict resolution. Default for the uncompacted-shape tests because most of them assert
     * on the strict/lenient pairing — that contract only exists in CPS mode.
     */
    private LogicalPlan replaceViewsWithoutCompaction(LogicalPlan plan) {
        return replaceViewsWithoutCompaction(plan, cpsViewResolver());
    }

    /**
     * Run view resolution without CPS — no {@link ViewShadowRelation}s in the output. Use this
     * when the test wants to demonstrate the non-CPS contract (no shadow emission, more
     * aggressive pre-index-resolution compaction since shadow-bearing {@link BranchPlan}s
     * don't get in the way of the outer rewrite chain).
     */
    private LogicalPlan replaceViewsWithoutCompactionNonCps(LogicalPlan plan) {
        return replaceViewsWithoutCompaction(plan, viewResolver);
    }

    private LogicalPlan replaceViewsWithoutCompaction(LogicalPlan plan, ViewResolver resolver) {
        return resolve(listener -> resolver.replaceViews(plan, null, true, false, this::parse, ViewBoundaryPreservation.NONE, listener))
            .plan();
    }

    private IndexViewOrigins indexViewOrigins(String query) {
        return resolve(
            listener -> viewResolver.replaceViews(query(query), null, true, false, this::parse, ViewBoundaryPreservation.NONE, listener)
        ).indexViewOrigins();
    }

    private Set<List<String>> viewChains(String query, String index) {
        return indexViewOrigins(query).chainsByPattern().get(index);
    }

    private InMemoryViewResolver cpsViewResolver() {
        var cpsDecider = new CrossProjectModeDecider(Settings.builder().put("serverless.cross_project.enabled", true).build());
        return viewService.getViewResolver(cpsDecider);
    }

    private LogicalPlan replaceViewsWithCPS(LogicalPlan plan) {
        return COMPACTION.apply(replaceViewsWithoutCompaction(plan, cpsViewResolver()));
    }

    private static final ViewCompaction COMPACTION = new ViewCompaction();

    /** Every index-pattern token named by an {@link UnresolvedRelation} in {@code plan}. */
    private static Set<String> relationPatterns(LogicalPlan plan) {
        Set<String> patterns = new HashSet<>();
        plan.forEachDown(UnresolvedRelation.class, ur -> {
            for (String pattern : ur.indexPattern().indexPattern().split(",")) {
                patterns.add(pattern.trim());
            }
        });
        return patterns;
    }

    private void addIndex(String name) {
        viewService.addIndex(projectId, name);
    }

    private void addAlias(String aliasName, String indexName) {
        viewService.addAlias(projectId, aliasName, indexName);
    }

    private void addDateMathIndex(String prefix) {
        addIndex(
            prefix + LocalDate.ofInstant(Instant.now(), ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyy.MM.dd", Locale.ROOT))
        );
    }

    private void addView(String name, String query) {
        addView(name, query, viewService);
    }

    private void addView(String name, String query, ViewService viewService) {
        addView(name, query, null, viewService);
    }

    private void addView(String name, String query, String description) {
        addView(name, query, description, viewService);
    }

    private void addView(String name, String query, String description, ViewService viewService) {
        PutViewAction.Request request = new PutViewAction.Request(
            ESTestCase.TEST_REQUEST_TIMEOUT,
            ESTestCase.TEST_REQUEST_TIMEOUT,
            new View(name, query, description)
        );
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> err = new AtomicReference<>(null);
        viewService.putView(projectId, request, ActionListener.wrap(r -> latch.countDown(), e -> {
            err.set(e);
            latch.countDown();
        }));
        try {
            // In-memory puts are synchronous, so we should never wait here
            assert latch.await(1, TimeUnit.MILLISECONDS) : "should never timeout";
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        if (err.get() != null) {
            throw new RuntimeException(err.get());
        }
    }

    private static void assertErrorAt(ParsingException e, int line, int column) {
        assertThat(e.getMessage(), e.getLineNumber(), equalTo(line));
        assertThat(e.getMessage(), e.getColumnNumber(), equalTo(column));
    }

    private EsqlStatement parse(String query, String viewName) {
        return TEST_PARSER.parseView(query, queryParams, EMPTY_INFERENCE_SETTINGS, viewName, QueryPragmas.EMPTY, EsqlFlags.DEFAULTS);
    }

    /**
     * Matcher that finds equivalence between views-based plans and sub-query based plans.
     * It currently ignores superfluous Subquery nodes and matches BranchPlan and UnionAll based
     * on sorting children.
     * If we fixed subquery parsing we could skip the sorting of children, and assert on child order too.
     */
    private static Matcher<LogicalPlan> matchesPlan(LogicalPlan plan) {
        return new TestLogicalPlanEqualTo(plan);
    }

    private static class TestLogicalPlanEqualTo extends BaseMatcher<LogicalPlan> {

        private final LogicalPlan expected;

        private TestLogicalPlanEqualTo(LogicalPlan expected) {
            this.expected = normalize(expected);
        }

        /**
         * Normalize view-based and sub-query based plans to the same structure, for easier comparison.
         * If Subqueries did not sort concrete indexes first and did not add superfluous Subquery nodes
         * we could simplify this a lot.
         * We also rewrite Alias name-ids to 0 because some queries will have different ids due to differences
         * in the way subqueries and views are processed.
         */
        private static LogicalPlan normalize(LogicalPlan plan) {
            // Transform up, to remove Subquery from children before sorting them
            return plan.transformUp(LogicalPlan.class, p -> switch (p) {
                // UnionAll here covers also BranchPlan, because we need to sort children of both
                case UnionAll v -> new UnionAll(v.source(), sortedChildren(v.children()), v.output());
                case Subquery s -> s.child(); // TODO: Remove Subquery node from subquery parsing
                default -> p.transformExpressionsDown(Alias.class, a -> a.withId(new NameId(0)));
            });
        }

        /**
         * Unfortunately the sub-query parser at LogicalPlanBuilder.visitRelation sorts indexes before subqueries,
         * so we need to make child sorting common here too.
         * TODO: Preferably change the subquery parsing to not sort like this.
         */
        private static List<LogicalPlan> sortedChildren(List<LogicalPlan> children) {
            return children.stream().sorted(Comparator.comparing(Node::toString)).toList();
        }

        @Override
        public boolean matches(Object o) {
            if (o instanceof LogicalPlan other) {
                return expected.toString().equals(normalize(other).toString());
            }
            return false;
        }

        @Override
        public void describeTo(Description description) {
            if (expected != null) {
                description.appendText(expected.toString());
            } else {
                description.appendText("null");
            }
        }

        @Override
        public void describeMismatch(Object item, Description description) {
            if (item instanceof LogicalPlan other) {
                description.appendText("was ").appendValue(normalize(other));
            } else {
                description.appendText("was ").appendValue(item);
            }
        }
    }

    /**
     * Matches if the iterable contains exactly {@code x} items from {@code plans} in any order.
     * For example, {@code matchesAnyXOf(2, a, b, c)} is equivalent to:
     * {@code anyOf(containsInAnyOrder(a, b), containsInAnyOrder(a, c), containsInAnyOrder(b, c))}
     */
    private static Matcher<Iterable<? extends LogicalPlan>> matchesAnyXOf(int x, LogicalPlan... plans) {
        if (x < 1) {
            throw new IllegalArgumentException("x must be >= 1");
        }
        List<Matcher<? super LogicalPlan>> matchers = Arrays.stream(plans)
            .<Matcher<? super LogicalPlan>>map(InMemoryViewServiceTests::matchesPlan)
            .toList();
        if (x >= matchers.size()) {
            return containsInAnyOrder(matchers);
        }
        List<Matcher<Iterable<? extends LogicalPlan>>> combinations = new ArrayList<>();
        generateCombinations(matchers, x, 0, new ArrayList<>(), combinations);
        @SuppressWarnings({ "unchecked", "rawtypes" })
        Matcher<Iterable<? extends LogicalPlan>>[] combinationsArray = combinations.toArray(new Matcher[0]);
        return anyOf(combinationsArray);
    }

    private static void generateCombinations(
        List<Matcher<? super LogicalPlan>> matchers,
        int size,
        int start,
        List<Matcher<? super LogicalPlan>> current,
        List<Matcher<Iterable<? extends LogicalPlan>>> result
    ) {
        if (current.size() == size) {
            Collection<Matcher<? super LogicalPlan>> combination = new ArrayList<>(current);
            result.add(containsInAnyOrder(combination));
            return;
        }
        for (int i = start; i < matchers.size(); i++) {
            current.add(matchers.get(i));
            generateCombinations(matchers, size, i + 1, current, result);
            current.removeLast();
        }
    }

    public void testDeleteMultipleViews() {
        addView("view1", "FROM emp");
        addView("view2", "FROM emp");
        addView("view3", "FROM emp");
        assertThat(viewService.list(projectId).size(), equalTo(3));

        deleteViews("view1", "view3");
        assertThat(viewService.list(projectId).size(), equalTo(1));
        assertNull(viewService.get(projectId, "view1"));
        assertNotNull(viewService.get(projectId, "view2"));
        assertNull(viewService.get(projectId, "view3"));
    }

    public void testDeleteEmptyListIsNoOp() {
        addView("view1", "FROM emp");
        deleteViews();
        assertNotNull(viewService.get(projectId, "view1"));
    }

    private void deleteViews(String... views) {
        PlainActionFuture<AcknowledgedResponse> future = new PlainActionFuture<>();
        viewService.deleteViews(projectId, TimeValue.ONE_MINUTE, TimeValue.ONE_MINUTE, List.of(views), future);
        assertTrue(future.actionGet().isAcknowledged());
    }

    protected LogicalPlan query(String e) {
        return query(e, new QueryParams());
    }

    LogicalPlan query(String e, QueryParams params) {
        return TEST_PARSER.parseQuery(e, params);
    }
}
