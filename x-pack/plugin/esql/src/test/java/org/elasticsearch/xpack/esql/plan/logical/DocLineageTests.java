/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.MissingEsField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.plan.logical.DocLineage.Branch;
import org.elasticsearch.xpack.esql.plan.logical.DocLineage.Kind;
import org.elasticsearch.xpack.esql.plan.logical.DocLineage.Merged;
import org.elasticsearch.xpack.esql.plan.logical.DocLineage.Result;
import org.elasticsearch.xpack.esql.plan.logical.highlight.HighlightSupport;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getFieldAttribute;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.relation;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * Exercises the document walk used by HIGHLIGHT and traces field origins through analyzed plans, so the attribute ids
 * and node shapes match those seen by the analyzer rules.
 */
public class DocLineageTests extends ESTestCase {

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    private static TestAnalyzer basic() {
        return analyzer().addEmployees("test")
            .addLanguagesLookup()
            .addEnrichPolicy("match", "languages", "language_code", "languages_idx", "mapping-languages.json");
    }

    private static Attribute output(LogicalPlan plan, String name) {
        return plan.output().stream().filter(a -> a.name().equals(name)).findFirst().orElseThrow(() -> new AssertionError(name));
    }

    /** Traces the column of the analyzed plan called {@code name} from the top of the plan. */
    private static Result trace(LogicalPlan plan, String name) {
        return DocLineage.trace(output(plan, name), plan, List.of());
    }

    private static <T extends LogicalPlan> T only(LogicalPlan plan, Class<T> type) {
        List<T> found = new ArrayList<>();
        plan.forEachDown(type, found::add);
        assertThat(found.toString(), found.size(), equalTo(1));
        return found.get(0);
    }

    private static List<String> names(List<LogicalPlan> nodes) {
        return nodes.stream().map(n -> n.getClass().getSimpleName()).toList();
    }

    private static void assertField(Result result, String fieldName, EsRelation relation) {
        assertThat(result.kind(), equalTo(Kind.FIELD));
        assertThat(result.field().name(), equalTo(fieldName));
        assertSame(relation, result.relation());
        assertNull(result.stoppedAt());
    }

    private static void assertStopped(Result result, Kind kind, Class<? extends LogicalPlan> at) {
        assertThat(result.kind(), equalTo(kind));
        assertNull(result.field());
        assertNull(result.relation());
        assertThat(result.stoppedAt(), instanceOf(at));
    }

    public void testWalkVisitsEveryDocPreservingNodeAndStopsAtTheRelation() {
        LogicalPlan plan = basic().query("FROM test | WHERE emp_no > 1 | SORT emp_no | KEEP emp_no, first_name | LIMIT 5");
        List<LogicalPlan> visited = new ArrayList<>();

        LogicalPlan stop = DocLineage.walk(plan, visited::add);

        assertThat(stop, instanceOf(EsRelation.class));
        assertThat(names(visited), contains("Limit", "Limit", "Project", "OrderBy", "Filter"));
        assertSame(plan, visited.get(0));
    }

    public void testWalkStopsAtTheFirstNodeThatMergesRows() {
        LogicalPlan plan = basic().query("FROM test | STATS c = COUNT(*) BY first_name | WHERE c > 1");
        List<LogicalPlan> visited = new ArrayList<>();

        LogicalPlan stop = DocLineage.walk(plan, visited::add);

        assertThat(stop, instanceOf(Aggregate.class));
        assertThat(names(visited), contains("Limit", "Filter"));
    }

    public void testWalkReturnsTheStartWhenItIsNotDocPreserving() {
        LogicalPlan relation = relation();
        List<LogicalPlan> visited = new ArrayList<>();

        assertSame(relation, DocLineage.walk(relation, visited::add));
        assertThat(visited, equalTo(List.of()));
    }

    public void testReplacedColumnsMapsRenameAndMvExpandTargets() {
        LogicalPlan plan = basic().query("FROM test | RENAME first_name AS a | MV_EXPAND languages | KEEP a, languages");
        AttributeMap.Builder<Attribute> replaced = AttributeMap.builder();

        DocLineage.walk(plan, node -> DocLineage.replacedColumns(node, replaced));

        MvExpand mvExpand = only(plan, MvExpand.class);
        Attribute firstName = output(only(plan, EsRelation.class), "first_name");
        AttributeMap<Attribute> map = replaced.build();
        assertThat(map.get(firstName), equalTo(output(plan, "a")));
        assertThat(map.get(mvExpand.target().toAttribute()), equalTo(mvExpand.expanded()));
        assertThat(map.size(), equalTo(2));
    }

    public void testReplacedColumnsIgnoresNodesThatReplaceNothing() {
        LogicalPlan plan = basic().query("FROM test | WHERE emp_no > 1 | SORT emp_no | KEEP emp_no, first_name");
        AttributeMap.Builder<Attribute> replaced = AttributeMap.builder();

        DocLineage.walk(plan, node -> DocLineage.replacedColumns(node, replaced));

        assertTrue(replaced.build().isEmpty());
    }

    public void testHighlightImplicitQueryRebindsBorrowedPredicates() {
        LogicalPlan plan = basic().query("""
            FROM test
            | WHERE MATCH(first_name, "fox") AND emp_no > 1
            | RENAME first_name AS given_name
            | WHERE MATCH(last_name, "hare")
            | MV_EXPAND last_name
            | KEEP given_name, last_name
            """);
        Or borrowed = as(HighlightSupport.collectImplicitQuery(plan, EMPTY).query(), Or.class);
        assertBorrowedMatch(borrowed.left(), output(plan, "last_name"), "hare");
        assertBorrowedMatch(borrowed.right(), output(plan, "given_name"), "fox");
    }

    public void testHighlightImplicitQueryWithoutFullTextPredicate() {
        LogicalPlan plan = basic().query("FROM test | WHERE emp_no > 1 | SORT emp_no");
        assertNull(HighlightSupport.collectImplicitQuery(plan, EMPTY).query());
    }

    private static void assertBorrowedMatch(Expression predicate, Attribute field, String text) {
        Match match = as(predicate, Match.class);
        assertEquals(field.id(), as(match.field(), Attribute.class).id());
        assertEquals(Literal.keyword(EMPTY, text), match.query());
    }

    public void testTraceFollowsRenameThenEvalAliasThenWhere() {
        LogicalPlan plan = basic().query("FROM test | RENAME first_name AS a | EVAL b = a | WHERE b IS NOT NULL | KEEP b");

        assertField(trace(plan, "b"), "first_name", only(plan, EsRelation.class));
    }

    public void testTraceFollowsAnAliasChainInOneEval() {
        LogicalPlan plan = basic().query("FROM test | EVAL b = first_name, c = b | KEEP c");

        assertField(trace(plan, "c"), "first_name", only(plan, EsRelation.class));
    }

    public void testTraceOfAComputedAliasChainInOneEvalIsComputedAtThatEval() {
        LogicalPlan plan = basic().query("FROM test | EVAL b = CONCAT(first_name, \"x\"), c = b | KEEP c");

        Result result = trace(plan, "c");

        assertStopped(result, Kind.COMPUTED, Eval.class);
        assertSame(only(plan, Eval.class), result.stoppedAt());
    }

    public void testTraceFollowsAliasChainsAcrossRenameAndEval() {
        LogicalPlan plan = basic().query(
            "FROM test | RENAME first_name AS a | EVAL b = a, c = b | RENAME c AS d | EVAL e = d, f = e | KEEP f"
        );

        assertField(trace(plan, "f"), "first_name", only(plan, EsRelation.class));
    }

    public void testTraceOfAComputedAliasChainAcrossRenameAndEvalIsComputedAtTheComputingEval() {
        LogicalPlan plan = basic().query("FROM test | EVAL b = CONCAT(first_name, \"x\") | RENAME b AS a | EVAL c = a, d = c | KEEP d");

        Result result = trace(plan, "d");

        assertStopped(result, Kind.COMPUTED, Eval.class);
        assertThat(((Eval) result.stoppedAt()).fields().get(0).name(), equalTo("b"));
    }

    public void testTraceOfAnUntouchedFieldPassesThroughEveryCommand() {
        LogicalPlan plan = basic().query("FROM test | WHERE emp_no > 1 | SORT emp_no | DROP last_name | LIMIT 5 | SAMPLE 0.5");

        assertField(trace(plan, "first_name"), "first_name", only(plan, EsRelation.class));
    }

    public void testRerankOverwritesTheScoreButNotAPreviousCopy() {
        LogicalPlan plan = analyzer().addDefaultIndex().addAnalysisTestsInferenceResolution().query("""
            FROM test
            | EVAL original = height
            | RERANK height = "dragons" ON first_name WITH {"inference_id": "reranking-inference-id"}
            | KEEP height, original, first_name
            """);
        EsRelation relation = only(plan, EsRelation.class);
        assertThat(only(plan, Rerank.class).scoreAttribute().id(), equalTo(output(relation, "height").id()));
        assertField(trace(plan, "original"), "height", relation);
        assertField(trace(plan, "first_name"), "first_name", relation);
        assertStopped(trace(plan, "height"), Kind.COMPUTED, Rerank.class);
    }

    public void testTraceResolvesAliasesOfTheCallsOwnEval() {
        // EVAL b = first_name, c = b, d = FUNC(c): the call reads c from the Eval it is in
        Eval eval = only(basic().query("FROM test | EVAL b = first_name, c = b, d = last_name"), Eval.class);
        List<Alias> before = eval.fields().subList(0, 2);
        Attribute c = before.get(1).toAttribute();

        assertField(DocLineage.trace(c, eval.child(), before), "first_name", only(eval, EsRelation.class));
    }

    public void testTraceOfASameEvalAliasThatComputesIsComputed() {
        Eval eval = only(basic().query("FROM test | EVAL b = CONCAT(first_name, \"x\"), c = b"), Eval.class);
        List<Alias> before = eval.fields().subList(0, 1);

        Result result = DocLineage.trace(before.get(0).toAttribute(), eval.child(), before);

        assertThat(result.kind(), equalTo(Kind.COMPUTED));
        assertNull(result.stoppedAt());
    }

    public void testTraceFollowsIdsNotNames() {
        // the new last_name is first_name, not the mapped last_name
        LogicalPlan plan = basic().query("FROM test | EVAL last_name = first_name | KEEP last_name");
        EsRelation relation = only(plan, EsRelation.class);
        Attribute mappedLastName = output(relation, "last_name");

        Result replaced = trace(plan, "last_name");
        assertField(replaced, "first_name", relation);
        assertThat(replaced.field().id(), not(equalTo(mappedLastName.id())));
    }

    public void testTraceOfAColumnThatReusesAFieldNameForAnExpressionIsComputed() {
        LogicalPlan plan = basic().query("FROM test | EVAL first_name = CONCAT(first_name, \"x\") | KEEP first_name");

        assertStopped(trace(plan, "first_name"), Kind.COMPUTED, Eval.class);
    }

    public void testTraceOfAnEvalExpressionIsComputed() {
        LogicalPlan plan = basic().query("FROM test | EVAL c = CONCAT(first_name, last_name) | WHERE c IS NOT NULL");

        assertStopped(trace(plan, "c"), Kind.COMPUTED, Eval.class);
    }

    public void testTraceOfAnInlineStatsAggregateIsComputed() {
        assumeTrue("INLINE STATS required", EsqlCapabilities.Cap.INLINE_STATS.isEnabled());
        LogicalPlan plan = basic().query("FROM test | INLINE STATS m = MAX(salary) BY first_name | KEEP m, first_name");

        assertStopped(trace(plan, "m"), Kind.COMPUTED, InlineStats.class);
        // INLINE STATS joins its aggregates back onto the rows, so the group key is still the document's field
        assertField(trace(plan, "first_name"), "first_name", only(plan, EsRelation.class));
    }

    public void testInlineStatsGroupingAliasTracesOnlyDirectCopies() {
        assumeTrue("INLINE STATS required", EsqlCapabilities.Cap.INLINE_STATS.isEnabled());
        LogicalPlan plan = basic().query("""
            FROM test
            | INLINE STATS c = COUNT(*) BY copied = first_name, derived = TO_UPPER(last_name)
            | KEEP copied, derived, c
            """);
        assertField(trace(plan, "copied"), "first_name", only(plan, EsRelation.class));
        assertStopped(trace(plan, "derived"), Kind.COMPUTED, InlineStats.class);
        assertStopped(trace(plan, "c"), Kind.COMPUTED, InlineStats.class);
    }

    public void testNullifiedColumnKeepsItsUnmappedOrigin() {
        LogicalPlan plan = basic().statement("SET unmapped_fields=\"nullify\"; FROM test | KEEP missing");
        Result result = trace(plan, "missing");
        assertField(result, "missing", only(plan, EsRelation.class));
        assertThat(result.field().field(), instanceOf(MissingEsField.class));
    }

    public void testTraceOfAnEnrichOutputIsComputed() {
        LogicalPlan plan = basic().query(
            "FROM test | EVAL x = TO_STRING(languages) | ENRICH languages ON x | KEEP language_name, first_name"
        );

        assertStopped(trace(plan, "language_name"), Kind.COMPUTED, Enrich.class);
        assertField(trace(plan, "first_name"), "first_name", only(plan, EsRelation.class));
    }

    public void testTraceOfCompoundOutputsIsComputed() {
        LogicalPlan dissect = basic().query("FROM test | DISSECT first_name \"%{a} %{b}\" | KEEP a, first_name");
        assertStopped(trace(dissect, "a"), Kind.COMPUTED, Dissect.class);
        assertField(trace(dissect, "first_name"), "first_name", only(dissect, EsRelation.class));

        LogicalPlan grok = basic().query("FROM test | GROK first_name \"%{WORD:a}\" | KEEP a, first_name");
        assertStopped(trace(grok, "a"), Kind.COMPUTED, Grok.class);
    }

    public void testTraceOfAMetadataColumnIsNotAField() {
        LogicalPlan plan = basic().query("FROM test METADATA _id | KEEP _id");

        assertStopped(trace(plan, "_id"), Kind.COMPUTED, EsRelation.class);
    }

    public void testTraceOfASyntheticColumnOfTheRelationIsNotAField() {
        FieldAttribute plain = getFieldAttribute("a");
        FieldAttribute converted = new FieldAttribute(EMPTY, null, null, "$$a$converted_to$keyword", plain.field(), true);
        EsRelation relation = relation().withAttributes(List.of(plain, converted));

        assertThat(DocLineage.trace(plain, relation, List.of()).kind(), equalTo(Kind.FIELD));
        assertStopped(DocLineage.trace(converted, relation, List.of()), Kind.COMPUTED, EsRelation.class);
    }

    public void testTraceOfAColumnTheRelationDoesNotOutputIsBroken() {
        EsRelation relation = relation().withAttributes(List.of(getFieldAttribute("a")));

        assertStopped(DocLineage.trace(getFieldAttribute("other"), relation, List.of()), Kind.BROKEN, EsRelation.class);
    }

    public void testTraceOfTheMvExpandedColumnIsMvExpanded() {
        LogicalPlan plan = basic().query("FROM test | MV_EXPAND languages | WHERE languages > 1");

        Result result = trace(plan, "languages");

        assertStopped(result, Kind.MV_EXPANDED, MvExpand.class);
        assertSame(only(plan, MvExpand.class), result.stoppedAt());
    }

    public void testTraceContinuesPastMvExpandOfAnotherColumn() {
        LogicalPlan plan = basic().query("FROM test | MV_EXPAND languages | KEEP first_name, languages");

        assertField(trace(plan, "first_name"), "first_name", only(plan, EsRelation.class));
    }

    public void testTraceContinuesPastNestedExpandOfAnotherColumn() {
        EsRelation relation = relation().withAttributes(List.of(getFieldAttribute("title"), getFieldAttribute("comments.author")));
        FieldAttribute expanded = getFieldAttribute("comments.text");
        NestedExpand expand = new NestedExpand(EMPTY, relation, null, "comments", List.of(expanded), List.of("text"));

        assertThat(DocLineage.trace(relation.output().get(0), expand, List.of()).kind(), equalTo(Kind.FIELD));
        // the expanded child columns are new attributes, not stored fields of the document row
        assertStopped(DocLineage.trace(expanded, expand, List.of()), Kind.COMPUTED, NestedExpand.class);
    }

    public void testTraceInsideAForkBranchReachesTheBranchRelation() {
        LogicalPlan plan = basic().query(
            "FROM test | FORK (WHERE emp_no > 1 | EVAL b = first_name) (WHERE emp_no > 2 | EVAL b = last_name)"
        );
        Fork fork = only(plan, Fork.class);
        LogicalPlan first = fork.children().get(0);
        LogicalPlan second = fork.children().get(1);

        assertField(trace(first, "b"), "first_name", only(first, EsRelation.class));
        assertField(trace(second, "b"), "last_name", only(second, EsRelation.class));
    }

    public void testTraceAfterForkTracesEveryBranch() {
        LogicalPlan plan = basic().query("FROM test | FORK (WHERE emp_no > 1) (WHERE emp_no > 2) | KEEP first_name");

        Result result = trace(plan, "first_name");

        assertBranchesRead(assertMerged(result, only(plan, Fork.class), null, 0, 1), "first_name");
    }

    public void testABranchWithoutTheColumnIsLeftOut() {
        LogicalPlan plan = basic().query("FROM test | FORK (KEEP emp_no) (KEEP emp_no, first_name) | KEEP first_name");

        assertBranchesRead(assertMerged(trace(plan, "first_name"), only(plan, Fork.class), null, 1), "first_name");
    }

    public void testABranchThatOnlyNullsTheColumnIsLeftOut() {
        LogicalPlan plan = basic().query(
            "FROM test | FORK (WHERE emp_no > 1 | EVAL first_name = TO_STRING(null)) (WHERE emp_no > 2) | KEEP first_name"
        );

        assertBranchesRead(assertMerged(trace(plan, "first_name"), only(plan, Fork.class), null, 1), "first_name");
    }

    public void testNoBranchWithTheColumnIsComputed() {
        LogicalPlan plan = basic().query("FROM test | FORK (EVAL x = TO_STRING(null)) (EVAL x = TO_STRING(null)) | KEEP x");

        Result result = trace(plan, "x");

        assertStopped(result, Kind.COMPUTED, Fork.class);
        assertNull(result.merged());
    }

    public void testAComputedBranchIsComputedInThatBranch() {
        LogicalPlan plan = basic().query(
            "FROM test | FORK (EVAL first_name = CONCAT(first_name, \"x\")) (WHERE emp_no > 2) | KEEP first_name"
        );
        Fork fork = only(plan, Fork.class);

        Merged merged = assertMerged(trace(plan, "first_name"), fork, null, 0, 1);
        assertStopped(merged.branches().get(0).trace(), Kind.COMPUTED, Eval.class);
        assertField(merged.branches().get(1).trace(), "first_name", only(fork.children().get(1), EsRelation.class));
    }

    public void testTraceAfterStatsIsBroken() {
        LogicalPlan plan = basic().query("FROM test | STATS c = COUNT(*) BY first_name | KEEP first_name");

        assertStopped(trace(plan, "first_name"), Kind.BROKEN, Aggregate.class);
    }

    public void testTraceContinuesPastFillNullOfAnotherColumn() {
        LogicalPlan plan = basic().query("FROM test | FILLNULL \"\" ON last_name | KEEP first_name");

        assertField(trace(plan, "first_name"), "first_name", only(plan, EsRelation.class));
    }

    public void testTraceContinuesPastFillNullThatFillsNothing() {
        LogicalPlan plan = basic().query("FROM test | FILLNULL NULL ON first_name | KEEP first_name");

        assertField(trace(plan, "first_name"), "first_name", only(plan, EsRelation.class));
    }

    public void testTraceOfAColumnFillNullFillsIsComputedAtFillNull() {
        for (String fill : List.of("\"\" ON first_name", "\"\" ON *", "DEFAULT ON first_name")) {
            LogicalPlan plan = basic().query("FROM test | FILLNULL " + fill + " | KEEP first_name");

            Result result = trace(plan, "first_name");

            assertStopped(result, Kind.COMPUTED, FillNull.class);
            assertSame(fill, only(plan, FillNull.class), result.stoppedAt());
        }
    }

    public void testTraceAfterLookupJoinIsBroken() {
        LogicalPlan plan = basic().query(
            "FROM test | EVAL language_code = languages | LOOKUP JOIN languages_lookup ON language_code | KEEP first_name"
        );

        assertStopped(trace(plan, "first_name"), Kind.BROKEN, Join.class);
    }

    /** {@code FORK} with two limited branches, then {@code fuse}, as {@code FUSE} needs the metadata of the document. */
    private static String fused(String fuse) {
        return """
            FROM test METADATA _id, _index, _score
            | FORK (WHERE first_name:"foo" | LIMIT 100) (WHERE first_name:"bar" | LIMIT 100)
            | %s
            | KEEP first_name, _score, _fork
            """.formatted(fuse);
    }

    /** The aggregation the analyzer turns {@code FUSE} into, over its score evaluation. */
    private static Aggregate fuseOf(LogicalPlan plan) {
        Aggregate fuse = only(plan, Aggregate.class);
        assertThat(fuse.sourceText(), startsWith("FUSE"));
        return fuse;
    }

    public void testTraceAfterFuseTracesEveryBranch() {
        LogicalPlan plan = basic().query(fused("FUSE"));

        assertBranchesRead(assertMerged(trace(plan, "first_name"), only(plan, Fork.class), fuseOf(plan), 0, 1), "first_name");
    }

    public void testFuseKeyedByTheDocumentInAnyOrder() {
        for (String fuse : List.of("FUSE KEY BY _id, _index", "FUSE KEY BY _index, _id", "FUSE LINEAR")) {
            LogicalPlan plan = basic().query(fused(fuse));

            assertMerged(trace(plan, "first_name"), only(plan, Fork.class), fuseOf(plan), 0, 1);
        }
    }

    /** Another key can put several documents in one group, whose {@code FIRST} is the field of only one of them. */
    public void testFuseByAnotherKeyIsBroken() {
        for (String fuse : List.of("FUSE KEY BY first_name", "FUSE KEY BY _id", "FUSE KEY BY _id, _index, first_name")) {
            LogicalPlan plan = basic().query(fused(fuse));

            Result result = trace(plan, "first_name");

            assertStopped(result, Kind.BROKEN, Aggregate.class);
            assertSame(fuse, fuseOf(plan), result.stoppedAt());
        }
    }

    public void testRenameBetweenForkAndFuseIsFollowed() {
        LogicalPlan plan = basic().query("""
            FROM test METADATA _id, _index, _score
            | FORK (WHERE first_name:"foo" | LIMIT 100) (WHERE first_name:"bar" | LIMIT 100)
            | RENAME first_name AS name
            | FUSE
            | KEEP name
            """);

        assertBranchesRead(assertMerged(trace(plan, "name"), only(plan, Fork.class), fuseOf(plan), 0, 1), "first_name");
    }

    /** {@code FUSE} sums the scores and collects the branch names: neither is a column of one document. */
    public void testTheScoreAndForkColumnsOfFuseAreBroken() {
        LogicalPlan plan = basic().query(fused("FUSE"));

        for (String column : List.of("_score", "_fork")) {
            Result result = trace(plan, column);
            assertStopped(result, Kind.BROKEN, Aggregate.class);
            assertSame(column, fuseOf(plan), result.stoppedAt());
        }
    }

    /** The aggregation of {@code FUSE} only passes on the field of one document when the documents come from a {@code FORK}. */
    public void testFuseWithoutAForkIsBroken() {
        LogicalPlan plan = basic().query("""
            FROM test METADATA _id, _index, _score
            | EVAL _fork = "fork1"
            | LIMIT 100
            | FUSE
            | KEEP first_name
            """);

        assertStopped(trace(plan, "first_name"), Kind.BROKEN, Aggregate.class);
    }

    /**
     * Only one {@code FUSE} is followed. By default a second {@code FUSE} groups by the columns the first one grouped by, which no
     * longer trace to the metadata of a document. Keyed by copies of {@code _id} and {@code _index} made before the {@code FORK},
     * which the first {@code FUSE} keeps like any other column, it groups by the document, and still breaks.
     */
    public void testASecondFuseIsBroken() {
        String query = """
            FROM test METADATA _id, _index, _score
            | EVAL doc_id = _id, doc_index = _index
            | FORK (WHERE first_name:"foo" | LIMIT 100) (WHERE first_name:"bar" | LIMIT 100)
            | FUSE
            | EVAL _fork = "fork1"
            | LIMIT 100
            | %s
            | KEEP first_name
            """;
        for (String secondFuse : List.of("FUSE", "FUSE KEY BY doc_id, doc_index")) {
            LogicalPlan plan = basic().query(query.formatted(secondFuse));
            List<Aggregate> fuses = plan.collect(Aggregate.class);
            assertThat(secondFuse, fuses.size(), equalTo(2));
            fuses.forEach(fuse -> assertThat(fuse.sourceText(), startsWith("FUSE")));

            Result result = trace(plan, "first_name");

            assertStopped(result, Kind.BROKEN, Aggregate.class);
            assertSame("the second FUSE, which the plan holds above the first: " + secondFuse, fuses.getFirst(), result.stoppedAt());
        }
    }

    /**
     * Asserts that {@code result} traced a column of {@code fork} into the branches at {@code branchIndices}, through the
     * aggregation {@code fuse} or right after the {@code FORK} when it is {@code null}.
     */
    private static Merged assertMerged(Result result, Fork fork, Aggregate fuse, int... branchIndices) {
        assertThat(result.kind(), equalTo(Kind.MERGED));
        assertNull(result.field());
        assertNull(result.relation());
        assertSame(fork, result.stoppedAt());
        Merged merged = result.merged();
        assertSame(fork, merged.fork());
        assertSame(fuse, merged.fuse());
        assertThat(merged.branches().stream().map(Branch::index).toList(), equalTo(IntStream.of(branchIndices).boxed().toList()));
        return merged;
    }

    /** Asserts that every branch of {@code merged} traces the column to {@code field} of the branch's own relation. */
    private static void assertBranchesRead(Merged merged, String field) {
        for (Branch branch : merged.branches()) {
            assertField(branch.trace(), field, only(merged.fork().children().get(branch.index()), EsRelation.class));
        }
    }
}
