/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.RelationClass;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.InSubquery;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.LetBinding;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NamedSubquery;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedMetadata;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;
import org.elasticsearch.xpack.esql.view.ViewResolver;

import java.util.Collections;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;

/**
 * Unit tests for {@link LetResolver}.
 */
public class LetResolverTests extends ESTestCase {

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    /** Parses the full statement (LET prefix included) and runs the resolver on it, exactly as EsqlSession does. */
    private static LogicalPlan parseAndResolveLet(String query) {
        var statement = EsqlTestUtils.TEST_PARSER.createStatement(query);
        return LetResolver.resolve(statement.plan(), statement.letBindings(), ViewResolver.DEFAULT_MAX_PLAN_NODES_COUNT);
    }

    private static LetResolver.Resolution resolveLet(String query) {
        var statement = EsqlTestUtils.TEST_PARSER.createStatement(query);
        return LetResolver.resolve(
            statement.plan(),
            statement.letBindings(),
            ViewResolver.DEFAULT_MAX_PLAN_NODES_COUNT,
            PlanSize.CLUSTER_SETTING_SOURCE
        );
    }

    /** Creates a bare UnresolvedRelation for the given pattern string. */
    private static UnresolvedRelation relation(String pattern) {
        return new UnresolvedRelation(EMPTY, new IndexPattern(EMPTY, pattern), false, Collections.emptyList(), IndexMode.STANDARD, null);
    }

    /** Builds {@code FROM <source>} followed by {@code length} chained LIMIT commands. */
    private static String limitChain(String source, int length) {
        return "FROM " + source + " | LIMIT 10".repeat(length);
    }

    private static UnresolvedRelation assertUnresolvedRelation(LogicalPlan plan, String indexPattern) {
        assertThat(plan, instanceOf(UnresolvedRelation.class));
        UnresolvedRelation relation = (UnresolvedRelation) plan;
        assertThat(relation.indexPattern().indexPattern(), is(indexPattern));
        return relation;
    }

    /** Asserts that {@code plan} is the {@link NamedSubquery} wrapper of the named subquery {@code name}, and returns the subquery body. */
    private static LogicalPlan binding(LogicalPlan plan, String name) {
        assertThat(plan, instanceOf(NamedSubquery.class));
        NamedSubquery named = (NamedSubquery) plan;
        assertThat(named.name(), is(name));
        assertThat(named.relationClass(), is(RelationClass.SUBQUERY));
        return named.child();
    }

    /** Asserts that {@code plan} is a Limit directly over a relation with the given pattern, i.e. {@code FROM x | LIMIT n}. */
    private static void assertLimitOver(LogicalPlan plan, String indexPattern) {
        assertThat(plan, instanceOf(Limit.class));
        assertUnresolvedRelation(((Limit) plan).child(), indexPattern);
    }

    // -----------------------------------------------------------------------
    // No-op when there are no named subqueries
    // -----------------------------------------------------------------------

    public void testEmptyBindingsReturnsSamePlan() {
        LogicalPlan plan = relation("some_index");
        LogicalPlan result = LetResolver.resolve(plan, List.of(), ViewResolver.DEFAULT_MAX_PLAN_NODES_COUNT);
        assertThat(result, sameInstance(plan));
    }

    // -----------------------------------------------------------------------
    // Subquery body substituted, wrapped in a NamedSubquery carrying the subquery name
    // -----------------------------------------------------------------------

    public void testBindingBodySubstitutedInNamedSubquery() {
        LogicalPlan result = parseAndResolveLet("LET top3 = (FROM base_index | LIMIT 3); FROM top3");
        assertLimitOver(binding(result, "top3"), "base_index");
    }

    // -----------------------------------------------------------------------
    // LET named subquery shadows an ES index with the same name
    // -----------------------------------------------------------------------

    public void testLetBindingShadowsIndexWithSameName() {
        // The LET named subquery called "languages" takes precedence over the ES index "languages".
        // FROM languages in the main query resolves to the subquery body, not the index.
        LogicalPlan result = parseAndResolveLet("LET languages = (FROM employees | LIMIT 5); FROM languages");
        assertLimitOver(binding(result, "languages"), "employees");
    }

    // -----------------------------------------------------------------------
    // Unmatched name → left as UnresolvedRelation
    // -----------------------------------------------------------------------

    public void testUnmatchedNameLeftAsUnresolvedRelation() {
        LogicalPlan result = parseAndResolveLet("LET known = (FROM some_index); FROM unknown_index | WHERE a IN (FROM known)");
        // "unknown_index" ≠ "known", should not be substituted
        assertThat(
            result.collect(UnresolvedRelation.class).stream().map(ur -> ur.indexPattern().indexPattern()).toList(),
            contains("unknown_index")
        );
    }

    // -----------------------------------------------------------------------
    // Unreferenced named subqueries
    // -----------------------------------------------------------------------

    /** An unreferenced named subquery is left out of the plan and reported, for the caller to analyze and to warn about. */
    public void testUnreferencedNamedSubqueryReported() {
        LetResolver.Resolution resolution = resolveLet("LET unused = (FROM no_such_index | EVAL x = no_such_fn(y)); ROW a = 1");
        assertThat(resolution.plan().collect(UnresolvedRelation.class), hasSize(0));
        assertThat(resolution.unreferenced(), hasSize(1));
        LetBinding unused = resolution.unreferenced().get(0);
        assertThat(unused.name(), equalTo("unused"));
        assertThat(
            unused.plan().collect(UnresolvedRelation.class).stream().map(ur -> ur.indexPattern().indexPattern()).toList(),
            contains("no_such_index")
        );
        assertThat(LetResolver.unreferencedWarning(unused), equalTo("Line 1:5: LET subquery [unused] is declared but never referenced"));
    }

    public void testSeveralUnreferencedNamedSubqueriesReported() {
        LetResolver.Resolution resolution = resolveLet("LET a = (FROM idx); LET b = (FROM idx); LET c = (FROM idx); FROM b");
        assertThat(resolution.unreferenced().stream().map(LetBinding::name).toList(), contains("a", "c"));
    }

    /**
     * A reference from a named subquery that is itself never referenced still counts: only the outer one is reported, and its
     * body has the inner one substituted, so analyzing it covers both.
     */
    public void testNamedSubqueryReferencedOnlyByUnreferencedOneIsPartOfIt() {
        LetResolver.Resolution resolution = resolveLet("LET a = (FROM idx | LIMIT 5); LET b = (FROM a | LIMIT 3); FROM other");
        assertThat(resolution.unreferenced().stream().map(LetBinding::name).toList(), contains("b"));
        LogicalPlan bBody = resolution.unreferenced().get(0).plan();
        assertThat(bBody, instanceOf(Limit.class));
        assertLimitOver(binding(((Limit) bBody).child(), "a"), "idx");
    }

    public void testUnreferencedWarningNamesTheView() {
        var statement = EsqlTestUtils.TEST_PARSER.createStatement("LET unused = (FROM idx); FROM other");
        LetBinding declared = statement.letBindings().get(0);
        LetBinding inView = new LetBinding(declared.source().withViewName("my_view"), declared.name(), declared.plan());
        assertThat(
            LetResolver.unreferencedWarning(inView),
            equalTo("Line 1:5 (in view [my_view]): LET subquery [unused] is declared but never referenced")
        );
    }

    public void testNamedSubqueryReferencedOnlyInInSubqueryAccepted() {
        LogicalPlan result = parseAndResolveLet("LET a = (FROM idx | KEEP x); FROM other | WHERE x IN (FROM a)");
        assertThat(
            result.collect(UnresolvedRelation.class).stream().map(ur -> ur.indexPattern().indexPattern()).toList(),
            contains("other")
        );
    }

    // -----------------------------------------------------------------------
    // Sequential (chained) scoping
    // -----------------------------------------------------------------------

    public void testChainedBindingsResolveLeftToRight() {
        // "a" in b's body resolves to a's body
        LogicalPlan result = parseAndResolveLet("LET a = (FROM base | LIMIT 5); LET b = (FROM a | LIMIT 3); FROM b");
        // "b" resolves to bBody with "a" substituted: Limit(Limit(base)), each body in its own named wrapper
        LogicalPlan bBody = binding(result, "b");
        assertThat(bBody, instanceOf(Limit.class));
        assertLimitOver(binding(((Limit) bBody).child(), "a"), "base");
    }

    // -----------------------------------------------------------------------
    // Forward references / cycle detection
    // -----------------------------------------------------------------------

    public void testLetResolutionSimpleCycle() {
        // body references its own subquery name
        expectThrows(
            VerificationException.class,
            containsString("Forward reference in LET subqueries: [a] cannot be referenced before its declaration"),
            () -> parseAndResolveLet("LET a = (FROM a | LIMIT 1); FROM a")
        );
    }

    public void testCycleDetectedThroughMixedPattern() {
        // "a,real_index" contains the subquery name "a" as a token — cycle.
        expectThrows(
            VerificationException.class,
            containsString("Forward reference in LET subqueries: [a] cannot be referenced before its declaration"),
            () -> parseAndResolveLet("LET a = (FROM a, real_index | LIMIT 1); FROM a")
        );
    }

    public void testForwardReferenceDetectedThroughMixedPattern() {
        // "b,real_index" in a's body contains the forward-reference "b".
        expectThrows(
            VerificationException.class,
            containsString("Forward reference in LET subqueries: [b] cannot be referenced before its declaration"),
            () -> parseAndResolveLet("LET a = (FROM b, real_index | LIMIT 1); LET b = (FROM base); FROM a")
        );
    }

    public void testForwardReferenceIsRejected() {
        expectThrows(
            VerificationException.class,
            containsString("Forward reference in LET subqueries: [b] cannot be referenced before its declaration"),
            () -> parseAndResolveLet("LET a = (FROM b | LIMIT 1); LET b = (FROM a | LIMIT 1); FROM a")
        );
    }

    public void testForwardReferenceInSubquery() {
        // substitute replaces InSubquery(x, UR("a")) and checkForCycles recurses into the subquery
        expectThrows(
            VerificationException.class,
            containsString("Forward reference in LET subqueries: [a] cannot be referenced before its declaration"),
            () -> parseAndResolveLet("LET a = (FROM base | WHERE x IN (FROM a) | LIMIT 1); FROM a")
        );
    }

    public void testForwardReferenceMultiColumnInSubquery() {
        // Same cycle as above but through a multi-column IN subquery.
        expectThrows(
            VerificationException.class,
            containsString("Forward reference in LET subqueries: [a] cannot be referenced before its declaration"),
            () -> parseAndResolveLet("LET a = (FROM base | WHERE (x, y) IN (FROM a) | LIMIT 1); FROM a")
        );
    }

    // -----------------------------------------------------------------------
    // Mixed FROM: subquery name alongside real index patterns
    // -----------------------------------------------------------------------

    public void testMixedFromBindingAndRealIndex() {
        // The UnresolvedRelation "top3,real_index" should be split: top3 → subquery body,
        // real_index → new UnresolvedRelation. The result is a UnionAll of the two.
        LogicalPlan result = parseAndResolveLet("LET top3 = (FROM logs | LIMIT 3); FROM top3, real_index");

        assertThat(result, instanceOf(UnionAll.class));
        List<LogicalPlan> children = ((UnionAll) result).children();
        assertThat(children, hasSize(2));
        assertLimitOver(binding(children.get(0), "top3"), "logs");
        assertUnresolvedRelation(children.get(1), "real_index");
    }

    public void testMixedFromTwoRealOneBinding() {
        // named subquery in the middle
        LogicalPlan result = parseAndResolveLet("LET top3 = (FROM logs | LIMIT 3); FROM real1, top3, real2");

        // all patterns that are not subquery names are grouped in one trailing relation → UnionAll of 2 parts:
        // bindingBody, UR("real1,real2")
        assertThat(result, instanceOf(UnionAll.class));
        List<LogicalPlan> children = ((UnionAll) result).children();
        assertThat(children, hasSize(2));
        assertLimitOver(binding(children.get(0), "top3"), "logs");
        assertUnresolvedRelation(children.get(1), "real1,real2");
    }

    public void testMixedFromBindingsInterleavedWithRealIndices() {
        LogicalPlan result = parseAndResolveLet("LET x = (FROM logs | LIMIT 1); LET y = (FROM metrics | LIMIT 1); FROM a, x, b, y");

        assertThat(result, instanceOf(UnionAll.class));
        List<LogicalPlan> children = ((UnionAll) result).children();
        assertThat(children, hasSize(3));
        assertLimitOver(binding(children.get(0), "x"), "logs");
        assertLimitOver(binding(children.get(1), "y"), "metrics");
        assertUnresolvedRelation(children.get(2), "a,b");
    }

    /**
     * A named subquery beside a literal subquery is a sibling of it: the union substitution builds for {@code real_index, top3} is
     * inlined into the parser's union for the {@code FROM}, rather than nested inside it as one opaque branch.
     */
    public void testMixedFromBindingBesideLiteralSubqueryIsFlat() {
        LogicalPlan result = parseAndResolveLet("LET top3 = (FROM logs | LIMIT 3); FROM real_index, top3, (FROM other)");

        assertThat(result, instanceOf(UnionAll.class));
        List<LogicalPlan> children = ((UnionAll) result).children();
        assertThat(children, hasSize(3));
        assertLimitOver(binding(children.get(0), "top3"), "logs");
        assertUnresolvedRelation(children.get(1), "real_index");
        // the literal subquery beside the named subquery stays unnamed
        assertThat(children.get(2), instanceOf(Subquery.class));
        assertThat(children.get(2), not(instanceOf(NamedSubquery.class)));
        assertUnresolvedRelation(((Subquery) children.get(2)).child(), "other");
    }

    public void testMixedInSubqueryBindingAndRealIndex() {
        // The InSubquery's subquery plan is UR("real_index_2,top3"); LetResolver should split it.
        LogicalPlan result = parseAndResolveLet(
            "LET top3 = (FROM logs | LIMIT 3); FROM real_index | WHERE field IN (FROM real_index_2, top3)"
        );

        Filter resultFilter = (Filter) result;
        InSubquery inSub = (InSubquery) resultFilter.condition();
        assertThat(inSub.subquery(), instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) inSub.subquery();
        assertThat(union.children(), hasSize(2));
        assertLimitOver(binding(union.children().get(0), "top3"), "logs");
        assertUnresolvedRelation(union.children().get(1), "real_index_2");
    }

    // -----------------------------------------------------------------------
    // Index patterns inside a binding body pass through untouched
    // -----------------------------------------------------------------------

    public void testBindingBodyOverIndexListIsLeftUntouched() {
        LogicalPlan result = parseAndResolveLet("LET x = (FROM employees, languages | LIMIT 5); FROM x");
        assertLimitOver(binding(result, "x"), "employees,languages");
    }

    public void testBindingBodyWithWildcardIsLeftUntouched() {
        LogicalPlan result = parseAndResolveLet("LET x = (FROM languages* | LIMIT 5); FROM x");
        assertLimitOver(binding(result, "x"), "languages*");
    }

    public void testBindingBodyWithDateMathIsLeftUntouched() {
        LogicalPlan result = parseAndResolveLet("LET x = (FROM <idx-{now/d}> | LIMIT 5); FROM x");
        assertLimitOver(binding(result, "x"), "<idx-{now/d}>");
    }

    public void testBindingBodyWithExclusionIsLeftUntouched() {
        LogicalPlan result = parseAndResolveLet("LET x = (FROM idx*, -idx_lookup | LIMIT 5); FROM x");
        assertLimitOver(binding(result, "x"), "idx*,-idx_lookup");
    }

    public void testBindingBodyWithRemotePatternIsLeftUntouched() {
        LogicalPlan result = parseAndResolveLet("LET x = (FROM remote:idx*, idx | LIMIT 5); FROM x");
        assertLimitOver(binding(result, "x"), "remote:idx*,idx");
    }

    /**
     * A binding body that reads an earlier binding alongside a list of indices, wildcards, exclusions, date math and remote
     * patterns: the earlier binding is substituted, and every other token is kept, in order, in one residual relation.
     */
    public void testBindingBodyMixingEarlierBindingWithPatterns() {
        LogicalPlan result = parseAndResolveLet(
            "LET a = (FROM base | LIMIT 1); LET b = (FROM other, a, other*, -other_x, <logs-{now/d}>, remote:idx* | LIMIT 5); FROM b"
        );
        LogicalPlan bBody = binding(result, "b");
        assertThat(bBody, instanceOf(Limit.class));
        LogicalPlan union = ((Limit) bBody).child();
        assertThat(union, instanceOf(UnionAll.class));
        List<LogicalPlan> children = union.children();
        assertThat(children, hasSize(2));
        assertLimitOver(binding(children.get(0), "a"), "base");
        assertUnresolvedRelation(children.get(1), "other,other*,-other_x,<logs-{now/d}>,remote:idx*");
    }

    /**
     * A remote pattern whose index part equals a binding name refers to the remote index, not the binding.
     */
    public void testRemotePatternNamedLikeBindingIsNotSubstituted() {
        LogicalPlan result = parseAndResolveLet("LET a = (FROM base | LIMIT 1); FROM a, remote:a");
        assertThat(result, instanceOf(UnionAll.class));
        List<LogicalPlan> children = result.children();
        assertThat(children, hasSize(2));
        assertLimitOver(binding(children.get(0), "a"), "base");
        assertUnresolvedRelation(children.get(1), "remote:a");
    }

    /**
     * Metadata fields on the body's {@code FROM} stay on the body's relation, however many patterns it lists.
     */
    public void testBindingBodyWithPatternsKeepsItsMetadataFields() {
        LogicalPlan result = parseAndResolveLet(
            "LET x = (FROM employees, languages*, -languages_lookup METADATA _index | LIMIT 5); FROM x"
        );
        LogicalPlan body = binding(result, "x");
        assertThat(body, instanceOf(Limit.class));
        assertThat(((Limit) body).child(), instanceOf(UnresolvedMetadata.class));
        UnresolvedMetadata metadata = (UnresolvedMetadata) ((Limit) body).child();
        assertThat(metadata.metadataFields(), hasSize(1));
        assertThat(metadata.metadataFields().get(0).name(), is("_index"));
        assertUnresolvedRelation(metadata.child(), "employees,languages*,-languages_lookup");
    }

    // -----------------------------------------------------------------------
    // Plan size limit protections
    // -----------------------------------------------------------------------

    private static final String MAX_PLAN_NODES_ERROR =
        "ES|QL query exceeded the maximum of [500] plan nodes allowed after expanding views, subqueries and FORKs.";

    public void testPlanSizeWithinLimit() {
        LogicalPlan result = parseAndResolveLet("LET b = (" + limitChain("src", 300) + "); FROM b");
        assertThat(binding(result, "b"), instanceOf(Limit.class));
    }

    public void testBindingExceedingPlanSizeIsRejected() {
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> parseAndResolveLet("LET b = (" + limitChain("src", 500) + "); FROM b")
        );
    }

    public void testChainedBindingsAccumulatePlanSize() {
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> parseAndResolveLet("LET a = (" + limitChain("src", 250) + "); LET b = (" + limitChain("a", 250) + "); FROM b")
        );
    }

    public void testMainQueryExceedingPlanSizeIsRejected() {
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> parseAndResolveLet("LET b = (FROM a); " + limitChain("b", 500))
        );
    }

    public void testPlanSizeIncludesSubqueryPlans() {
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> parseAndResolveLet("LET b = (" + limitChain("src", 250) + "); FROM b, (FROM b) | WHERE x > 0")
        );
    }

    public void testPlanSizeIncludesInSubqueryPlans() {
        expectThrows(
            VerificationException.class,
            startsWith(MAX_PLAN_NODES_ERROR),
            () -> parseAndResolveLet(
                "LET b = (" + limitChain("src", 205) + "); " + limitChain("main", 100) + " | WHERE x IN (FROM b) | WHERE y IN (FROM b)"
            )
        );
    }

    public void testSharedBindingExpansionIsRejectedWithoutExpanding() {
        // 2^50 leaves if expanded; sizes are tracked arithmetically, so this must be rejected promptly.
        StringBuilder query = new StringBuilder("LET b0 = (FROM src); ");
        for (int i = 1; i < 50; i++) {
            String previous = "b" + (i - 1);
            query.append("LET b").append(i).append(" = (FROM ").append(previous).append(", ").append(previous).append("); ");
        }
        query.append("FROM b49");
        expectThrows(VerificationException.class, startsWith(MAX_PLAN_NODES_ERROR), () -> parseAndResolveLet(query.toString()));
    }

    public void testForkInLetReferenceAccepted() {
        parseAndResolveLet("LET q = (FROM a | FORK (WHERE x > 0) (WHERE x < 0)); FROM q | FORK (WHERE y > 0) (WHERE y < 0)");
        parseAndResolveLet(
            "LET q = (FROM a | FORK (WHERE x > 0) (WHERE x < 0)); LET r = (FROM q | FORK (WHERE y > 0) (WHERE y < 0)); FROM r"
        );
        parseAndResolveLet(
            "LET q = (FROM a | FORK (WHERE x > 0) (WHERE x < 0)); FROM b | WHERE x IN (FROM q | FORK (WHERE y > 0) (WHERE y < 0))"
        );
        parseAndResolveLet("LET q = (FROM a | FORK (WHERE x > 0) (WHERE x < 0)); FROM q, b | FORK (WHERE y > 0) (WHERE y < 0)");
        parseAndResolveLet(
            "LET q = (FROM a | FORK (WHERE x > 0) (WHERE x < 0)); FROM b | WHERE x IN (FROM q) | FORK (WHERE y > 0) (WHERE y < 0)"
        );
    }

    /**
     * Each named subquery adds a FORK over the previous one; the chain goes over the plan size limit. FORKs nested through subqueries in
     * the main query are rejected by the parser already, by the branch count.
     */
    public void testBigForkExpansionRejected() {
        StringBuilder insideLet = new StringBuilder("LET f0 = (FROM a | FORK (WHERE x > 0) (WHERE x < 0));");
        for (int i = 1; i < 40; i++) {
            insideLet.append(" LET f").append(i).append(" = (FROM f").append(i - 1).append(" | FORK (WHERE x > 0) (WHERE x < 0));");
        }
        insideLet.append(" FROM f39");
        expectThrows(VerificationException.class, containsString(MAX_PLAN_NODES_ERROR), () -> parseAndResolveLet(insideLet.toString()));

        StringBuilder outsideLet = new StringBuilder("FROM q | FORK (WHERE x > 0) (WHERE x < 0)");
        for (int i = 0; i < 8; i++) {
            outsideLet = new StringBuilder("FROM (" + outsideLet + "), b | FORK (WHERE x > 0) (WHERE x < 0)");
        }
        String statement = "LET q = (FROM a); " + outsideLet;
        expectThrows(VerificationException.class, containsString("exceeding the limit of 128"), () -> parseAndResolveLet(statement));
    }

    // -----------------------------------------------------------------------
    // Substitution into multiple positions
    // -----------------------------------------------------------------------

    public void testSubstitutionIntoMultiplePositions() {
        // "snap" is referenced in three distinct positions: a union branch, a nested subquery branch and an IN subquery.
        LogicalPlan result = parseAndResolveLet(
            "LET snap = (FROM src | LIMIT 10); FROM snap, (FROM snap | LIMIT 10) | WHERE x IN (FROM snap)"
        );

        // Every occurrence of "snap" is replaced by the body.
        assertThat(result, instanceOf(Filter.class));
        Filter filter = (Filter) result;
        assertThat(filter.child(), instanceOf(UnionAll.class));
        List<LogicalPlan> branches = ((UnionAll) filter.child()).children();
        assertThat(branches, hasSize(2));
        assertLimitOver(binding(branches.get(0), "snap"), "src");
        List<UnresolvedRelation> nested = branches.get(1).collect(UnresolvedRelation.class);
        assertThat(nested, hasSize(1));
        assertThat(nested.get(0).indexPattern().indexPattern(), is("src"));
        assertThat(filter.condition(), instanceOf(InSubquery.class));
        assertLimitOver(binding(((InSubquery) filter.condition()).subquery(), "snap"), "src");
    }

    // -----------------------------------------------------------------------
    // TS source: a named subquery cannot replace a time-series relation
    // -----------------------------------------------------------------------

    public void testBindingAsTsSourceIsRejected() {
        expectThrows(
            ParsingException.class,
            containsString("Subqueries are not supported in TS command"),
            () -> parseAndResolveLet("LET b = (FROM idx | LIMIT 10); TS b")
        );
    }

    public void testBindingInMixedTsSourceIsRejected() {
        expectThrows(
            ParsingException.class,
            containsString("Subqueries are not supported in TS command"),
            () -> parseAndResolveLet("LET b = (FROM idx | LIMIT 10); TS tsdb_index, b")
        );
    }

    public void testTsSourceNotMatchingAnyBindingIsLeftAlone() {
        LogicalPlan result = parseAndResolveLet("LET b = (FROM idx | KEEP host); TS tsdb_index | WHERE host IN (FROM b)");
        List<UnresolvedRelation> relations = result.collect(UnresolvedRelation.class);
        assertThat(relations, hasSize(1));
        assertThat(relations.get(0).indexPattern().indexPattern(), equalTo("tsdb_index"));
        assertThat(relations.get(0).indexMode(), is(IndexMode.TIME_SERIES));
    }

    // -----------------------------------------------------------------------
    // Source commands other than FROM inside a named subquery
    // -----------------------------------------------------------------------

    public void testBindingWithRowSource() {
        LogicalPlan result = parseAndResolveLet("LET r = (ROW a = 1, b = 2 | WHERE a > 0 | LIMIT 1); FROM r | KEEP a");
        assertThat(result, instanceOf(Project.class));
        LogicalPlan limit = binding(((Project) result).child(), "r");
        assertThat(limit, instanceOf(Limit.class));
        assertThat(limit.collect(Row.class), hasSize(1));
    }

    public void testBindingWithTsSource() {
        LogicalPlan result = parseAndResolveLet("LET t = (TS idx | LIMIT 1); FROM t");
        assertThat(binding(result, "t"), instanceOf(Limit.class));
        var relations = result.collect(UnresolvedRelation.class);
        assertThat(relations, hasSize(1));
        assertThat(relations.get(0).indexMode(), is(IndexMode.TIME_SERIES));
    }

    // -----------------------------------------------------------------------
    // LOOKUP JOIN right-hand side
    // -----------------------------------------------------------------------

    public void testBindingAsLookupJoinRightSideIsRejected() {
        // Without the check this reached the physical planner and failed with a 500 "unsupported logical plan node [Join]".
        assumeTrue("requires JOIN_LOOKUP_V12 capability", EsqlCapabilities.Cap.JOIN_LOOKUP_V12.isEnabled());
        expectThrows(
            ParsingException.class,
            containsString("Subqueries are not supported in LOOKUP JOIN"),
            () -> parseAndResolveLet("LET x = (FROM sample_data METADATA _index); FROM sample_data | LOOKUP JOIN x ON @timestamp")
        );
    }

    public void testLookupJoinOnNonBindingNameIsLeftAlone() {
        assumeTrue("requires JOIN_LOOKUP_V12 capability", EsqlCapabilities.Cap.JOIN_LOOKUP_V12.isEnabled());
        LogicalPlan result = parseAndResolveLet("LET x = (FROM sample_data); FROM x | LOOKUP JOIN lookup_idx ON @timestamp");
        var relations = result.collect(UnresolvedRelation.class);
        assertThat(relations, hasSize(2));
        assertThat(relations.get(1).indexMode(), is(IndexMode.LOOKUP));
        assertThat(relations.get(1).indexPattern().indexPattern(), is("lookup_idx"));
    }

    // -----------------------------------------------------------------------
    // JOIN on a subquery: a bare name is short for FROM name
    // -----------------------------------------------------------------------

    /**
     * {@code JOIN x} is short for {@code JOIN (FROM x)}, so a named subquery can be joined by its name, with each join keyword form.
     */
    public void testBindingAsSubqueryJoinTarget() {
        assumeTrue("requires JOIN_ON_SUBQUERY capability", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        for (String join : List.of("LEFT OUTER JOIN", "LEFT JOIN", "INNER JOIN", "JOIN")) {
            LogicalPlan result = parseAndResolveLet("LET x = (FROM base | LIMIT 3); FROM main | " + join + " x ON key");
            SubqueryJoin subqueryJoin = as(result, SubqueryJoin.class);
            assertUnresolvedRelation(subqueryJoin.left(), "main");
            assertLimitOver(binding(subqueryJoin.right(), "x"), "base");
        }
    }

    /**
     * The bare target of {@code JOIN} is a {@code FROM} relation, so a named subquery shadows an index of the same name there
     * too, and a name that isn't one is left for index resolution.
     */
    public void testSubqueryJoinTargetResolvesLikeFrom() {
        assumeTrue("requires JOIN_ON_SUBQUERY capability", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        LogicalPlan result = parseAndResolveLet("LET languages = (FROM base | LIMIT 3); FROM main | LEFT JOIN languages ON key");
        assertLimitOver(binding(as(result, SubqueryJoin.class).right(), "languages"), "base");

        result = parseAndResolveLet("LET x = (FROM base | LIMIT 3); FROM x | JOIN other ON key");
        SubqueryJoin subqueryJoin = as(result, SubqueryJoin.class);
        assertLimitOver(binding(subqueryJoin.left(), "x"), "base");
        assertUnresolvedRelation(subqueryJoin.right(), "other");
    }

    // -----------------------------------------------------------------------
    // Current behavior with wildcard and exclusion patterns
    // -----------------------------------------------------------------------

    /**
     * Captures CURRENT behavior: a wildcard pattern such as {@code x*} is matched against subquery names by exact string, so it
     * never matches the named subquery {@code x}. The relation is left for field-caps, which resolves it against indices.
     */
    public void testCurrentBehaviorWildcardPatternDoesNotMatchBinding() {
        LogicalPlan result = parseAndResolveLet("LET x = (FROM sample_data METADATA _index); FROM x, x*");
        assertThat(result, instanceOf(UnionAll.class));
        List<LogicalPlan> children = ((UnionAll) result).children();
        assertThat(children, hasSize(2));
        binding(children.get(0), "x");
        assertUnresolvedRelation(children.get(1), "x*");
    }

    /**
     * Captures CURRENT behavior: the exclusion {@code -x} is not recognized as the named subquery {@code x}, so it is
     * passed through untouched to index resolution, where it is a no-op because no index matches {@code x}.
     */
    public void testCurrentBehaviorExclusionPatternDoesNotMatchBinding() {
        LogicalPlan result = parseAndResolveLet("LET x = (FROM sample_data METADATA _index); FROM x, sample_data, -x");
        assertThat(result, instanceOf(UnionAll.class));
        List<LogicalPlan> children = ((UnionAll) result).children();
        assertThat(children, hasSize(2));
        binding(children.get(0), "x");
        assertUnresolvedRelation(children.get(1), "sample_data,-x");
    }
}
