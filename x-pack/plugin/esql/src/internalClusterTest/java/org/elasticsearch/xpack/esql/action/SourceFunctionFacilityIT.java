/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.SourceCommand;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunction;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionInvocation;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionSignature;
import org.elasticsearch.xpack.esql.view.PutViewAction;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.elasticsearch.action.support.WriteRequest.RefreshPolicy.IMMEDIATE;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * The source function facility driven by a query, with a function that exists only here.
 * <p>
 * Everything else covering this facility stops at a plan: the parser tests stop at the unresolved call, the
 * resolver tests start from a hand-built one. Neither notices if the resolver stops being called at all —
 * deleting its invocation from {@code EsqlSession} leaves every one of them green, which is what this exists to
 * catch. It is also the only place the analyzer sees a function's relation: beside an index pattern under a
 * union, and under a {@code METADATA} clause whose names the leaf does not carry.
 * <p>
 * The function is defined in the test rather than being one that ships, because that is the only way to show the
 * shared path was not shaped by a real function's needs.
 */
public class SourceFunctionFacilityIT extends AbstractEsqlIntegTestCase {

    /** Registers the test function in place of this node's set, which on this branch is empty anyway. */
    public static final class EsqlWithTestSourceFunction extends EsqlPluginWithEnterpriseOrTrialLicense {
        @Override
        protected List<SourceFunction> sourceFunctions() {
            return List.of(new Letters(), new Indexed());
        }
    }

    /**
     * One required argument, one {@code KEYWORD} column, one row per character of it — argument-dependent in both
     * its rows and its row count, so a test can tell the argument reached it. It builds its leaf by hand, which is
     * all the facility asks for: {@code toRelation} completes with any {@link LeafPlan}.
     */
    private static final class Letters implements SourceFunction {

        @Override
        public String name() {
            return "letters";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("of"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            char[] letters = call.string(0).toCharArray();
            BytesRefBlock block;
            try (BytesRefBlock.Builder builder = PlannerUtils.NON_BREAKING_BLOCK_FACTORY.newBytesRefBlockBuilder(letters.length)) {
                for (char c : letters) {
                    builder.appendBytesRef(new BytesRef(String.valueOf(c)));
                }
                block = builder.build();
            }
            listener.onResponse(
                new LocalRelation(
                    call.source(),
                    List.of(new ReferenceAttribute(Source.EMPTY, "letter", DataType.KEYWORD)),
                    LocalSupplier.of(new Page(letters.length, block))
                )
            );
        }
    }

    /**
     * Returns an <i>unresolved</i> leaf over the pattern it was handed, which the ordinary analyzer then resolves
     * into an index read. This is the contract's second arm — a function whose columns are only knowable by
     * looking returns an unresolved relation rather than one it built itself — and nothing else in the tree takes
     * it.
     * <p>
     * It also pins where the facility sits in the pipeline, which no other test here does. Resolution runs before
     * pre-analysis, and pre-analysis is where a source leaf's fields are collected; move the resolver after it and
     * this leaf arrives at the analyzer still unresolved, while every function that builds its own relation goes
     * on passing.
     */
    private static final class Indexed implements SourceFunction {

        @Override
        public String name() {
            return "indexed";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("pattern"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            // The METADATA names are threaded on rather than dropped, which is what lets this leaf bind _index
            // where Letters leaves it to be null-filled.
            listener.onResponse(
                new UnresolvedRelation(
                    call.source(),
                    new IndexPattern(call.source(), call.string(0)),
                    false,
                    metadataFields,
                    null,
                    SourceCommand.FROM
                )
            );
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(EsqlPluginWithEnterpriseOrTrialLicense.class);
        return CollectionUtils.appendToCopy(plugins, EsqlWithTestSourceFunction.class);
    }

    @Before
    public void checkCapability() {
        assumeTrue("source functions are snapshot-only", EsqlCapabilities.Cap.FROM_SOURCE_FUNCTION.isEnabled());
    }

    /** The whole path: a parsed query, a registered function, rows out. */
    public void testAFunctionInAQueryReturnsItsRows() {
        try (EsqlQueryResponse response = run("FROM letters(\"abc\")")) {
            assertThat(response.columns().stream().map(c -> c.name()).toList(), contains("letter"));
            assertThat(getValuesList(response), hasSize(3));
            assertThat(getValuesList(response).get(0).get(0), equalTo("a"));
        }
    }

    /** The argument reaches the function, rather than the function answering the same way regardless. */
    public void testTheArgumentDecidesTheRows() {
        try (EsqlQueryResponse response = run("FROM letters(\"ab\")")) {
            assertThat(getValuesList(response), hasSize(2));
        }
        try (EsqlQueryResponse response = run("FROM letters(\"abcde\")")) {
            assertThat(getValuesList(response), hasSize(5));
        }
    }

    /** The rest of the language reaches the rows, which is the point of a relation rather than an endpoint. */
    public void testTheRowsComposeWithTheLanguage() {
        try (EsqlQueryResponse response = run("FROM letters(\"abcabc\") | STATS n = COUNT(*) BY letter | SORT letter")) {
            assertThat(getValuesList(response), hasSize(3));
            assertThat(getValuesList(response).get(0).get(0), equalTo(2L));
        }
    }

    /** A source list is heterogeneous, so a function's relation has to survive the analyzer beside an index. */
    public void testAFunctionBesideAnIndexPattern() {
        assertAcked(client().admin().indices().prepareCreate("facility_index").setMapping("letter", "type=keyword"));
        client().prepareIndex("facility_index").setSource("letter", "z").setRefreshPolicy(IMMEDIATE).get();

        try (EsqlQueryResponse response = run("FROM facility_index, letters(\"ab\") | SORT letter")) {
            assertThat(getValuesList(response), hasSize(3));
            assertThat(getValuesList(response).get(2).get(0), equalTo("z"));
        }
    }

    /**
     * A leaf that binds no metadata still answers a METADATA clause, because the analyzer fills a name absent
     * from a leaf's output with null. A function that binds no metadata leans on that, and nothing else in the
     * tree exercises the claim over a source function.
     */
    public void testMetadataOverAFunctionIsNullFilled() {
        try (EsqlQueryResponse response = run("FROM letters(\"ab\") METADATA _index | KEEP letter, _index")) {
            assertThat(response.columns().stream().map(c -> c.name()).toList(), contains("letter", "_index"));
            assertThat(getValuesList(response), hasSize(2));
            assertThat(getValuesList(response).get(0).get(1), equalTo(null));
        }
    }

    /**
     * One call written, one relation per branch. FORK hands every branch the one plan above it, so a call
     * written once stands under each branch -- and each of those places is asked on its own, so each branch
     * reads a relation built for it.
     * <p>
     * Which is what keeps a page safe here without the facility touching it. Were one relation installed under
     * both, its page would be released by whichever branch read first and the second would find it gone. There
     * is no shared page to lose, and that matches the rest of the pipeline: every branch is planned into its
     * own fragment.
     */
    public void testACallUnderEveryForkBranchIsAskedPerBranch() {
        try (
            EsqlQueryResponse response = run(
                "FROM letters(\"abc\") | FORK (WHERE letter == \"a\") (WHERE letter == \"b\") | STATS c = COUNT(*)"
            )
        ) {
            assertThat(getValuesList(response), hasSize(1));
            assertThat(getValuesList(response).get(0).get(0), equalTo(2L));
        }
    }

    /** LET splices its bound plan in by reference, so a call inside it is reached from each reference and asked at each. */
    public void testACallUnderEveryLetReferenceIsAskedPerReference() {
        try (EsqlQueryResponse response = run("""
            LET l = (FROM letters("abc"));
            FROM l, (FROM l | WHERE letter == "a")
            | STATS c = COUNT(*)
            """)) {
            assertThat(getValuesList(response), hasSize(1));
            assertThat(getValuesList(response).get(0).get(0), equalTo(4L));
        }
    }

    /** An unknown name is answered by the facility, at the call, rather than read as a missing index. */
    public void testAnUnknownFunctionNamesTheOnesThatExist() {
        var e = expectThrows(ParsingException.class, () -> run("FROM nosuchfunction(\"a\")").close());
        assertThat(e.getMessage(), containsString("unknown source function [nosuchfunction]"));
        assertThat(e.getMessage(), containsString("letters"));
    }

    /**
     * The contract's unresolved arm, end to end: the function returns a leaf it has not resolved and the rows come
     * back from the index, so the analyzer resolved it rather than the function answering with rows of its own.
     * <p>
     * The row count is randomized because a fixed one does not discriminate — a function returning a relation it
     * built by hand satisfies an assertion on rows it could have hardcoded, which is exactly the arm this is here
     * to tell apart. A count chosen per run cannot be answered without looking.
     */
    public void testAFunctionMayReturnAnUnresolvedLeaf() {
        int docs = randomIntBetween(2, 8);
        assertAcked(client().admin().indices().prepareCreate("unresolved_leaf_index").setMapping("letter", "type=keyword"));
        for (int i = 0; i < docs; i++) {
            client().prepareIndex("unresolved_leaf_index").setSource("letter", "y").setRefreshPolicy(IMMEDIATE).get();
        }

        try (EsqlQueryResponse response = run("FROM indexed(\"unresolved_leaf_index\")")) {
            assertThat(response.columns().stream().map(c -> c.name()).toList(), contains("letter"));
            assertThat(getValuesList(response), hasSize(docs));
            assertThat(getValuesList(response).get(0).get(0), equalTo("y"));
        }
    }

    /**
     * The other half of what {@link #testMetadataOverAFunctionIsNullFilled} claims. The METADATA names reach every
     * leaf in the source list; a leaf that carries them answers with the real value, so the null there is the
     * analyzer filling a name that leaf does not bind rather than the names never arriving.
     */
    public void testMetadataOverAnUnresolvedLeafIsBoundNotNullFilled() {
        assertAcked(client().admin().indices().prepareCreate("metadata_leaf_index").setMapping("letter", "type=keyword"));
        client().prepareIndex("metadata_leaf_index").setSource("letter", "y").setRefreshPolicy(IMMEDIATE).get();

        try (EsqlQueryResponse response = run("FROM indexed(\"metadata_leaf_index\") METADATA _index | KEEP letter, _index")) {
            assertThat(getValuesList(response), hasSize(1));
            assertThat(getValuesList(response).get(0).get(1), equalTo("metadata_leaf_index"));
        }
    }

    /**
     * Both arms in one source list. A function describes one leaf and never assumes it is alone, so a relation a
     * function built and a relation the analyzer resolved have to survive beside each other — and the two calls
     * bind concurrently, each into its own slot.
     */
    public void testBothArmsOfTheContractInOneSourceList() {
        assertAcked(client().admin().indices().prepareCreate("both_arms_index").setMapping("letter", "type=keyword"));
        client().prepareIndex("both_arms_index").setSource("letter", "y").setRefreshPolicy(IMMEDIATE).get();

        try (EsqlQueryResponse response = run("FROM letters(\"ab\"), indexed(\"both_arms_index\") | SORT letter")) {
            assertThat(getValuesList(response), hasSize(3));
            assertThat(getValuesList(response).get(0).get(0), equalTo("a"));
            assertThat(getValuesList(response).get(2).get(0), equalTo("y"));
        }
    }

    /**
     * Which column comes first when a call and a subquery are written beside each other: whichever was written
     * first. Their outputs are named differently here on purpose -- every other case in this class gives both
     * sides the column {@code letter}, so none of them can see an ordering at all, and before this was pinned the
     * subquery's columns came first in both orders.
     */
    public void testTheWrittenOrderOfACallAndASubqueryDecidesColumnOrder() {
        assertAcked(client().admin().indices().prepareCreate("order_index").setMapping("indexed_letter", "type=keyword"));
        client().prepareIndex("order_index").setSource("indexed_letter", "z").setRefreshPolicy(IMMEDIATE).get();

        try (EsqlQueryResponse response = run("FROM letters(\"a\"), (FROM order_index)")) {
            assertThat(response.columns().stream().map(c -> c.name()).toList(), contains("letter", "indexed_letter"));
        }
        try (EsqlQueryResponse response = run("FROM (FROM order_index), letters(\"a\")")) {
            assertThat(response.columns().stream().map(c -> c.name()).toList(), contains("indexed_letter", "letter"));
        }
    }

    /**
     * A call inside a subquery, and a call beside one in the same source list in both orders. The lexer leaves and
     * re-enters {@code FROM_MODE} around a subquery's closing parenthesis and a call's name, so either transition can
     * regress on its own: no other test here writes a subquery, and none writes one beside a call.
     */
    public void testACallInsideAndBesideASubquery() {
        assertAcked(client().admin().indices().prepareCreate("subquery_index").setMapping("letter", "type=keyword"));
        client().prepareIndex("subquery_index").setSource("letter", "z").setRefreshPolicy(IMMEDIATE).get();

        try (EsqlQueryResponse response = run("FROM (FROM letters(\"ab\")) | STATS c = COUNT(*)")) {
            assertThat(getValuesList(response).get(0).get(0), equalTo(2L));
        }
        try (EsqlQueryResponse response = run("FROM (FROM subquery_index), letters(\"ab\") | STATS c = COUNT(*)")) {
            assertThat(getValuesList(response).get(0).get(0), equalTo(3L));
        }
        try (EsqlQueryResponse response = run("FROM letters(\"ab\"), (FROM subquery_index) | STATS c = COUNT(*)")) {
            assertThat(getValuesList(response).get(0).get(0), equalTo(3L));
        }
    }

    /**
     * A call whose plan hangs off an {@code IN (subquery)} expression rather than off a plan's children. The walk
     * that finds calls descends plan children only, so this leaf is reachable solely because view resolution
     * rewrites the subquery into a join first. Move this pass ahead of that one and the leaf is never seen, with
     * every other test here still green.
     */
    public void testACallInsideAnInSubquery() {
        assertAcked(client().admin().indices().prepareCreate("in_subquery_index").setMapping("letter", "type=keyword"));
        client().prepareIndex("in_subquery_index").setSource("letter", "z").setRefreshPolicy(IMMEDIATE).get();
        client().prepareIndex("in_subquery_index").setSource("letter", "q").setRefreshPolicy(IMMEDIATE).get();

        try (EsqlQueryResponse response = run("FROM in_subquery_index | WHERE letter IN (FROM letters(\"z\") | KEEP letter)")) {
            assertThat(getValuesList(response), hasSize(1));
            assertThat(getValuesList(response).get(0).get(0), equalTo("z"));
        }
    }

    /**
     * FORK over a source list holding both a call and an index pattern, so a relation the function built per
     * branch and one the analyzer resolved per visit are read by every branch together.
     */
    public void testAForkOverACallBesideAnIndexPattern() {
        assertAcked(client().admin().indices().prepareCreate("fork_hetero_index").setMapping("letter", "type=keyword"));
        client().prepareIndex("fork_hetero_index").setSource("letter", "z").setRefreshPolicy(IMMEDIATE).get();

        try (
            EsqlQueryResponse response = run(
                "FROM fork_hetero_index, letters(\"ab\") | FORK (WHERE letter == \"a\") (WHERE letter == \"z\") | STATS c = COUNT(*)"
            )
        ) {
            assertThat(getValuesList(response).get(0).get(0), equalTo(2L));
        }
    }

    /**
     * FORK over the contract's unresolved arm. Both arms are asked per place now, so this differs from the
     * built-relation arm only in who completes the leaf -- and that difference is only reached by a
     * multi-branch query.
     */
    public void testAForkOverAnUnresolvedLeaf() {
        assertAcked(client().admin().indices().prepareCreate("fork_unresolved_index").setMapping("letter", "type=keyword"));
        client().prepareIndex("fork_unresolved_index").setSource("letter", "a").setRefreshPolicy(IMMEDIATE).get();
        client().prepareIndex("fork_unresolved_index").setSource("letter", "b").setRefreshPolicy(IMMEDIATE).get();

        try (
            EsqlQueryResponse response = run(
                "FROM indexed(\"fork_unresolved_index\") | FORK (WHERE letter == \"a\") (WHERE letter == \"b\") | STATS c = COUNT(*)"
            )
        ) {
            assertThat(getValuesList(response).get(0).get(0), equalTo(2L));
        }
    }

    /**
     * A call inside a view body, which is the one way a call enters a plan that the user did not write there.
     * <p>
     * It is what fixes where this resolver runs: view expansion parses the body and splices it in, so a call in a
     * body exists only after that pass, and resolution has to follow it. Reachable rather than hypothetical --
     * nothing refuses it -- so it is asserted rather than described, and a query naming only the view gets the
     * function's rows.
     */
    public void testACallInsideAViewBody() {
        putView("letters_view", "FROM letters(\"abc\")");

        try (EsqlQueryResponse response = run("FROM letters_view | SORT letter")) {
            assertThat(response.columns().stream().map(c -> c.name()).toList(), contains("letter"));
            assertThat(getValuesList(response).stream().map(r -> r.get(0)).toList(), contains("a", "b", "c"));
        }
    }

    /** And the view composes like any other source: the rows carry on through the rest of the query. */
    public void testAViewOverACallComposesWithTheLanguage() {
        putView("letters_view_stats", "FROM letters(\"abcd\")");

        try (EsqlQueryResponse response = run("FROM letters_view_stats | WHERE letter != \"a\" | STATS c = COUNT(*)")) {
            assertThat(getValuesList(response).get(0).get(0), equalTo(3L));
        }
    }

    /**
     * One view named twice in one source list, its body holding a call: the rows arrive once, not twice. A
     * repeated source name is one source, exactly as {@code FROM idx, idx} is one index, so the second reference
     * adds no branch and the call in the body is made once.
     * <p>
     * Pinned with the single-reference count beside it rather than with a literal, because the number is not the
     * point: the point is which shape a repeated view produces. It is one leaf, not two leaves that happen to be
     * equal -- which is the shape {@code SourceFunctionResolver} would have to keep safe, and the reason its
     * substitution is keyed by identity.
     */
    public void testOneViewNamedTwiceReadsItsRowsOnce() {
        putView("letters_view_twice", "FROM letters(\"abc\")");

        long once;
        try (EsqlQueryResponse response = run("FROM letters_view_twice | STATS c = COUNT(*)")) {
            once = (Long) getValuesList(response).get(0).get(0);
        }
        try (EsqlQueryResponse response = run("FROM letters_view_twice, letters_view_twice | STATS c = COUNT(*)")) {
            assertThat(getValuesList(response).get(0).get(0), equalTo(once));
        }
    }

    /** A call beside the view that holds another call, so two calls reach one plan by two different routes. */
    public void testACallBesideAViewHoldingACall() {
        putView("letters_view_beside", "FROM letters(\"ab\")");

        try (EsqlQueryResponse response = run("FROM letters_view_beside, letters(\"c\") | STATS c = COUNT(*)")) {
            assertThat(getValuesList(response).get(0).get(0), equalTo(3L));
        }
    }

    /**
     * A view a function hands back is refused through the lookup the node is wired with, which is view resolution's
     * authorized one: the unit tests stand a fake in for it, so this is what pins the wiring. The {@code ::data} form
     * is refused for the view it names, which only the real lookup reads that way.
     */
    public void testAViewAFunctionReturnsIsRefused() {
        putView("refused_view", "FROM letters(\"a\")");
        for (String name : List.of("refused_view", "refused_view::data")) {
            var e = expectThrows(ParsingException.class, () -> run("FROM indexed(\"" + name + "\")").close());
            assertThat(e.getMessage(), containsString("source function [indexed] cannot read view [refused_view]"));
        }
    }

    private void putView(String name, String query) {
        assertAcked(
            client().execute(
                PutViewAction.INSTANCE,
                new PutViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new View(name, query))
            )
        );
    }

}
