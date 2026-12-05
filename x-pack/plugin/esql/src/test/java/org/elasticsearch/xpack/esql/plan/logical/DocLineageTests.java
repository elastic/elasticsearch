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
import org.elasticsearch.xpack.esql.core.type.MissingEsField;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.plan.logical.DocLineage.Kind;
import org.elasticsearch.xpack.esql.plan.logical.DocLineage.Result;
import org.elasticsearch.xpack.esql.plan.logical.highlight.HighlightSupport;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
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
 * {@link DocLineage#walk} and {@link DocLineage#replacedColumns} must do what {@code HighlightSupport} does today, and
 * {@link DocLineage#trace} must stop where the rules in the plan say. Plans come from the analyzer, so attribute ids and
 * node shapes are the ones the rule will see, except where a test builds a node by hand because no query produces it.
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

    /**
     * The walk is the loop {@code HighlightSupport.collectImplicitQuery} runs today. Rebuilding that method's result from
     * the core, over plans that rename and expand columns between WHEREs, must give the same query.
     */
    public void testCoreReproducesHighlightSupportImplicitQuery() {
        for (String query : List.of(
            "FROM test | WHERE MATCH(first_name, \"x\") | RENAME first_name AS a | WHERE MATCH(last_name, \"y\")",
            "FROM test | WHERE MATCH(languages, \"2\") AND MATCH(first_name, \"z\") | MV_EXPAND languages | KEEP languages, first_name",
            "FROM test | WHERE MATCH(first_name, \"x\") | RENAME first_name AS a | KEEP a, emp_no",
            "FROM test | WHERE emp_no > 1 | SORT emp_no"
        )) {
            LogicalPlan plan = basic().query(query);
            Expression expected = HighlightSupport.collectImplicitQuery(plan, EMPTY).query();

            List<Expression> predicates = new ArrayList<>();
            AttributeMap.Builder<Attribute> lineage = AttributeMap.builder();
            DocLineage.walk(plan, node -> {
                if (node instanceof Filter filter) {
                    AttributeMap<Attribute> renames = lineage.build();
                    for (Expression conjunct : Predicates.splitAnd(filter.condition())) {
                        if (HighlightSupport.isSupportedImplicitPredicate(conjunct)) {
                            predicates.add(
                                renames.isEmpty() ? conjunct : conjunct.transformUp(Attribute.class, a -> renames.resolve(a, a))
                            );
                        }
                    }
                } else {
                    DocLineage.replacedColumns(node, lineage);
                }
            });

            Expression actual = predicates.isEmpty() ? null : Predicates.combineOrWithSource(predicates, EMPTY);
            assertThat(query, actual, equalTo(expected));
        }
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

    public void testTraceAfterForkIsBroken() {
        LogicalPlan plan = basic().query("FROM test | FORK (WHERE emp_no > 1) (WHERE emp_no > 2) | KEEP first_name");

        assertStopped(trace(plan, "first_name"), Kind.BROKEN, Fork.class);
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

    public void testTraceAfterFuseIsBroken() {
        LogicalPlan plan = basic().query("""
            FROM test METADATA _id, _index, _score
            | FORK (WHERE first_name:"foo" | LIMIT 100) (WHERE first_name:"bar" | LIMIT 100)
            | FUSE
            | KEEP first_name
            """);

        // the analyzer turns FUSE into an Aggregate over its score evaluation
        Result result = trace(plan, "first_name");

        assertStopped(result, Kind.BROKEN, Aggregate.class);
        assertThat(result.stoppedAt().sourceText(), startsWith("FUSE"));
    }
}
