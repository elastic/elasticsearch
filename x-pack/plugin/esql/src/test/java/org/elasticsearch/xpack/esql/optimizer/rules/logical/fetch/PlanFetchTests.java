/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch;

import org.apache.logging.log4j.Level;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.xpack.core.enrich.EnrichPolicy;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils;
import org.elasticsearch.xpack.esql.analysis.AnalyzerTests;
import org.elasticsearch.xpack.esql.analysis.rules.ResolveHighlightIndexKey;
import org.elasticsearch.xpack.esql.approximation.ApproximationPlan;
import org.elasticsearch.xpack.esql.approximation.ApproximationSettings;
import org.elasticsearch.xpack.esql.approximation.ApproximationVerifier;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.KeywordEsField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.core.type.TextEsField;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.First;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FirstDocId;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSnippets;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.SemanticChunksRelation;
import org.elasticsearch.xpack.esql.optimizer.TestPlannerOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Fetch;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FetchExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.HighlightExec;
import org.elasticsearch.xpack.esql.plan.physical.MergeExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plan.physical.inference.RerankExec;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags.FetchPhaseMode;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.plugin.QuerySnapshots;
import org.elasticsearch.xpack.esql.plugin.ReductionPlan;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.compute.operator.topn.TopNOperator.InputOrdering.SORTED;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;

public class PlanFetchTests extends ESTestCase {

    private static final String DEFAULT_LIMIT_WARNING = "No limit defined, adding default limit of [1000]";

    private static final EsqlFlags DISABLED = EsqlFlags.withFetchPhase(FetchPhaseMode.DISABLED);
    private static final EsqlFlags AUTO = EsqlFlags.withFetchPhase(FetchPhaseMode.AUTO);
    private static final EsqlFlags ALWAYS = EsqlFlags.withFetchPhase(FetchPhaseMode.ALWAYS);

    /** Two branches that each cut their rows. The cut after the merge picks the rows of the result. */
    private static final String FORK_BRANCHES =
        " | FORK (WHERE salary > 1000 | SORT hire_date DESC | LIMIT 50) (WHERE languages > 2 | SORT hire_date DESC | LIMIT 50)";

    /** A {@code FORK} with a branch that aggregates its rows, so no row of that branch has one document. */
    private static final String FORK_WITH_STATS = "FROM employees"
        + " | FORK (WHERE salary > 1000 | SORT hire_date DESC | LIMIT 50)"
        + " (STATS hire_date = MAX(hire_date) BY first_name | SORT hire_date DESC | LIMIT 5)"
        + " | SORT hire_date DESC | LIMIT 10 | KEEP first_name, hire_date";

    private static final String BASIC =
        "FROM employees | WHERE salary > 1000 | SORT hire_date DESC | LIMIT 10 | KEEP first_name, emp_no, hire_date";

    /**
     * The data nodes send the documents and the sort key, and the coordinator fetches the other columns for the
     * winners.
     */
    public void testTopN() {
        FetchExec fetch = single(plan(BASIC), FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("emp_no", "first_name")));
        assertThat(fetch.indexPattern(), equalTo("employees"));
        assertTrue(EsQueryExec.isDocAttribute(fetch.doc()));

        TopNExec coordinatorCut = as(narrowed(fetch).child(), TopNExec.class);
        assertThat(coordinatorCut.inputOrdering(), equalTo(SORTED));
        ExchangeExec exchange = as(coordinatorCut.child(), ExchangeExec.class);
        assertThat(names(exchange.output()), equalTo(List.of("_doc", "hire_date")));
        assertThat(exchange.output().getFirst(), equalTo(fetch.doc()));

        FragmentExec fragment = as(exchange.child(), FragmentExec.class);
        Project fragmentRoot = as(fragment.fragment(), Project.class);
        assertThat(fragmentRoot.output(), equalTo(exchange.output()));
        EsRelation relation = fragment.fragment().collect(EsRelation.class).getFirst();
        assertThat(relation.output().getFirst(), equalTo(fetch.doc()));

        // the cut now carries narrow rows: the documents and the sort key, plus what any TopN of _doc reserves to load them
        assertThat(
            coordinatorCut.estimatedRowSize(),
            lessThanOrEqualTo(
                DataType.DOC_DATA_TYPE.estimatedSize() + DocVector.SHARD_SEGMENT_DOC_MAP_PER_ROW_OVERHEAD + DataType.DATETIME
                    .estimatedSize()
            )
        );
    }

    /** The cut reads the sort key, so it crosses the exchange even when the query does not return it. */
    public void testSortKeyNotReturned() {
        FetchExec fetch = single(plan("FROM employees | SORT hire_date | LIMIT 10 | KEEP first_name"), FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("first_name")));
        assertThat(names(fetch.child().output()), equalTo(List.of("_doc", "hire_date")));
    }

    /**
     * A plain {@code LIMIT}, written or the default one, keeps the plan eager in every mode, also when it would defer
     * {@code _source}: the coordinator drops few of the rows the data nodes load.
     */
    public void testAPlainLimitStaysEager() {
        String query = "FROM employees METADATA _source | LIMIT 10 | KEEP first_name, _source";
        assertEager(plan(query, ALWAYS));
        assertEager(plan(query, AUTO));
        assertEager(plan("FROM employees | KEEP first_name", ALWAYS));
        assertWarnings(DEFAULT_LIMIT_WARNING);
    }

    /** Without KEEP the query still returns the columns it returned before, in the same order, and never the documents. */
    public void testWithoutKeep() {
        String query = "FROM employees | SORT emp_no | LIMIT 5";
        PhysicalPlan eager = plan(query, DISABLED);
        PhysicalPlan fetched = plan(query);
        ProjectExec restore = as(fetched, ProjectExec.class);
        assertThat(restore.child(), instanceOf(FetchExec.class));
        assertThat(namesAndTypes(fetched.output()), equalTo(namesAndTypes(eager.output())));
    }

    /** A value computed before the cut crosses as a value, its inputs stay on the data node. */
    public void testEvalBeforeTheCut() {
        FetchExec fetch = single(
            plan("FROM employees | EVAL raise = salary * 2 | SORT hire_date | LIMIT 10 | KEEP raise, first_name"),
            FetchExec.class
        );
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("first_name")));
        assertThat(names(fetch.child().output()), equalTo(List.of("_doc", "hire_date", "raise")));
    }

    /**
     * The data node loads {@code emp_no} to compute the sort key, so it crosses as a value instead of being read a second
     * time. With nothing else to fetch, the plan stays eager.
     */
    public void testColumnOfAComputedSortKeyIsNotFetched() {
        assertEager(plan("FROM employees | SORT emp_no + 1 | LIMIT 10 | KEEP emp_no"));

        FetchExec fetch = single(plan("FROM employees | SORT emp_no + 1 | LIMIT 10 | KEEP emp_no, first_name"), FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("first_name")));
        assertThat(fetch.child().output().stream().map(Attribute::name).toList(), hasItem("emp_no"));
    }

    /** WHERE, EVAL and RENAME after the cut run on the coordinator, over the fetched columns. */
    public void testWhereEvalAndRenameAfterTheCut() {
        PhysicalPlan plan = plan(
            "FROM employees | SORT hire_date | LIMIT 10 | WHERE salary > 1000 | EVAL monthly = salary / 12 "
                + "| RENAME first_name AS name | KEEP name, monthly"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("first_name", "salary")));
    }

    /**
     * {@code HIGHLIGHT} after the cut runs on the coordinator over the fetched text of the winners, so the fields it
     * highlights are fetched instead of crossing the exchange.
     */
    public void testHighlightAfterTheCutFetchesTheFieldsItHighlights() {
        PhysicalPlan plan = plan(
            books(),
            "FROM books | SORT year | LIMIT 10 | HIGHLIGHT \"ring\" ON title | KEEP book_no, highlight_title"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("book_no", "title")));
        assertThat(names(fetch.child().output()), equalTo(List.of("_doc", "year")));
        assertThat("the highlight reads the fetched text", single(plan, HighlightExec.class).child(), sameInstance(fetch));
    }

    /**
     * The optimizer moves the sort and the limit below a {@code HIGHLIGHT}, so a {@code HIGHLIGHT} written before them
     * still follows the cut and the plan gets the fetch phase.
     */
    public void testHighlightWrittenBeforeTheSortFollowsTheCut() {
        PhysicalPlan plan = plan(
            books(),
            "FROM books | HIGHLIGHT \"ring\" ON title | SORT year | LIMIT 10 | KEEP book_no, highlight_title"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("book_no", "title")));
        assertThat(single(plan, HighlightExec.class).child(), sameInstance(fetch));
    }

    /**
     * A sort on a generated highlight column keeps {@code HIGHLIGHT} before the cut, on the data nodes. The highlight
     * crosses the exchange as a value and the other columns are fetched.
     */
    public void testHighlightBeforeTheCutRunsOnTheDataNodes() {
        PhysicalPlan plan = plan(
            books(),
            "FROM books | HIGHLIGHT \"ring\" ON title | SORT highlight_title | LIMIT 10 | KEEP book_no, highlight_title"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("book_no")));
        assertThat(names(fetch.child().output()), equalTo(List.of("_doc", "highlight_title")));
    }

    /**
     * When the indices disagree on the analyzer of a highlighted field, {@code HIGHLIGHT} also reads the index of each row.
     * The optimizer copies {@code _index} into the key after the cut, so {@code _index} is fetched with the text, and only
     * the documents and the sort key cross the exchange.
     */
    public void testHighlightFetchesTheIndexOfEachRowWithTheText() {
        TestAnalyzer books = AnalyzerTests.booksWithConflictingTitleAnalyzer().minimumTransportVersion(TransportVersion.current());
        PhysicalPlan plan = plan(
            books,
            "FROM books* | SORT book_no | LIMIT 10 | HIGHLIGHT \"ring\" ON title | KEEP book_no, highlight_title"
        );
        assertThat(single(plan, HighlightExec.class).indexKey().name(), equalTo(ResolveHighlightIndexKey.INDEX_KEY_NAME));
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("title", "_index")));
        assertThat(names(fetch.child().output()), equalTo(List.of("_doc", "book_no")));
    }

    /** {@code _score} comes from the query, not from the document, so it crosses the exchange. The rest is fetched. */
    public void testScoreStaysEager() {
        FetchExec fetch = single(
            plan("FROM employees METADATA _score | WHERE first_name == \"x\" | SORT _score DESC | LIMIT 10 | KEEP first_name, _score"),
            FetchExec.class
        );
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("first_name")));
        assertThat(names(fetch.child().output()), equalTo(List.of("_doc", "_score")));
    }

    public void testSourceIsFetched() {
        FetchExec fetch = single(plan("FROM employees METADATA _source | SORT emp_no | LIMIT 3 | KEEP _source"), FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("_source")));
    }

    /** The extraction preference applies to the data drivers. The fetch side always loads the plain values. */
    public void testExtractionPreferenceDoesNotDisableTheFetch() {
        Configuration configuration = configuration(
            Settings.builder().put(QueryPragmas.FIELD_EXTRACT_PREFERENCE.getKey(), MappedFieldType.FieldExtractPreference.STORED).build()
        );
        single(plan(BASIC, ALWAYS, configuration, TransportVersion.current()), FetchExec.class);
    }

    /**
     * The coordinator splits the plan at the exchange. The data nodes plan their side like any other: node-level late
     * materialization cuts the rows of the node's shards once more, and the documents leave the node with the sort key.
     */
    public void testSplits() {
        Configuration configuration = configuration(Settings.EMPTY);
        PhysicalPlan plan = plan(BASIC, ALWAYS, configuration, TransportVersion.current());
        Tuple<PhysicalPlan, PhysicalPlan> coordinatorAndData = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(plan, configuration);
        assertThat(coordinatorAndData.v1().collect(FetchExec.class), hasSize(1));
        ExchangeSinkExec dataNodePlan = as(coordinatorAndData.v2(), ExchangeSinkExec.class);
        assertThat(names(dataNodePlan.output()), equalTo(List.of("_doc", "hire_date")));

        ReductionPlan reduction = ComputeService.reductionPlan(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(false),
            configuration,
            configuration.newFoldContext(),
            dataNodePlan,
            true,
            true,
            null
        );
        TopNExec nodeCut = single(reduction.nodeReducePlan(), TopNExec.class);
        assertThat(nodeCut.child(), instanceOf(ExchangeSourceExec.class));
        assertThat(names(reduction.nodeReducePlan().output()), equalTo(List.of("_doc", "hire_date")));
        assertThat(names(reduction.dataNodePlan().output()), equalTo(List.of("_doc", "hire_date")));
    }

    /** Nothing turns the rule on but {@link EsqlFlags#fetchPhaseMode()}. */
    public void testRunsOnlyWhenTheFlagsEnableIt() {
        assertEager(plan(BASIC, DISABLED));
        single(plan(BASIC, ALWAYS), FetchExec.class);
    }

    /**
     * With {@code AUTO}, a {@code TopN} that defers {@code _source} gets the fetch phase. The round trip is paid anyway,
     * so the other columns the cut doesn't read are fetched with it.
     */
    public void testAutoFetchesATopNThatDefersTheSource() {
        FetchExec fetch = single(
            plan("FROM employees METADATA _source | SORT hire_date | LIMIT 10 | KEEP first_name, _source, hire_date", AUTO),
            FetchExec.class
        );
        assertThat(names(fetch.fetchedAttributes()), containsInAnyOrder("first_name", "_source"));
    }

    /** With {@code AUTO}, a {@code TopN} that defers no {@code _source} saves too little to pay for the round trip. */
    public void testAutoKeepsATopNWithoutTheSourceEager() {
        assertEager(plan(BASIC, AUTO));
        assertThat("the plan can use the fetch phase", plan(BASIC, ALWAYS).collect(FetchExec.class), hasSize(1));
    }

    /**
     * With {@code AUTO}, a {@code TopN} that defers the chunks of a {@code semantic_text} field gets the fetch phase
     * without {@code _source}: the data nodes would score the chunks of every candidate row.
     */
    public void testAutoFetchesATopNThatDefersSemanticChunks() {
        SemanticChunksRelation relation = SemanticChunksRelation.create();
        TopN cut = topN(relation.relation(), relation.message());
        LogicalPlan plan = new Project(Source.EMPTY, cut, List.of(relation.message(), relation.chunks()));
        assertThat(
            single(applyTo(plan, AUTO, TransportVersion.current()), Fetch.class).fetchedAttributes(),
            equalTo(List.of(relation.chunks()))
        );

        LogicalPlan withoutChunks = new Project(Source.EMPTY, cut, List.of(relation.message(), relation.body()));
        assertThat(applyTo(withoutChunks, AUTO, TransportVersion.current()), sameInstance(withoutChunks));
    }

    /**
     * Lucene can't filter on the chunks of a {@code semantic_text} field, so a filter before the cut scores them for every
     * candidate row. They stay eager rather than being scored again for the winners, and {@code AUTO} doesn't count them.
     */
    public void testChunksFilteredBeforeTheCutStayEager() {
        SemanticChunksRelation relation = SemanticChunksRelation.create();
        Filter filter = new Filter(Source.EMPTY, relation.relation(), new IsNotNull(Source.EMPTY, relation.chunks()));
        TopN cut = topN(filter, relation.message());
        LogicalPlan plan = new Project(Source.EMPTY, cut, List.of(relation.message(), relation.chunks(), relation.body()));
        assertThat(
            single(applyTo(plan, ALWAYS, TransportVersion.current()), Fetch.class).fetchedAttributes(),
            equalTo(List.of(relation.body()))
        );
        assertThat(applyTo(plan, AUTO, TransportVersion.current()), sameInstance(plan));
    }

    /**
     * With {@code AUTO}, a relation with one shard stays eager. Its data node cuts the rows down to the global winners,
     * and node-level late materialization loads the deferred columns of those only.
     */
    public void testAutoKeepsASingleShardEager() {
        String query = "FROM employees METADATA _source | SORT hire_date | LIMIT 10 | KEEP first_name, _source";
        assertEager(plan(employeesWithShards(1), query, AUTO, configuration(Settings.EMPTY)));
        assertThat(
            "the same query over three shards gets the fetch phase",
            plan(employeesWithShards(3), query, AUTO, configuration(Settings.EMPTY)).collect(FetchExec.class),
            hasSize(1)
        );
    }

    /**
     * The rule narrows the cut to the documents and the columns that cross as values, and fetches the rest above it.
     * Below the cut, the relation and every projection add {@code _doc}.
     */
    public void testFetchesAboveTheNarrowedCut() {
        Project restore = as(logicalPlan(BASIC, ALWAYS), Project.class);
        Fetch fetch = as(restore.child(), Fetch.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("emp_no", "first_name")));
        Project narrowed = as(fetch.child(), Project.class);
        assertThat(names(narrowed.output()), equalTo(List.of("_doc", "hire_date")));
        assertThat(narrowed.output().getFirst(), equalTo(fetch.doc()));
        TopN cut = as(narrowed.child(), TopN.class);
        EsRelation relation = single(cut, EsRelation.class);
        assertThat(relation.output().getFirst(), equalTo(fetch.doc()));
    }

    /**
     * The relation produces a {@code _doc} of its own and every projection keeps it, so it reaches the root of a plan
     * whose commands pass the columns of their input on.
     */
    public void testEveryProjectionKeepsTheDocOfItsRelation() {
        LogicalPlan eager = logicalPlan("FROM employees | EVAL x = salary + 1 | SORT x | LIMIT 10 | KEEP first_name, x", DISABLED);
        LogicalPlan carried = PlanFetch.carryDocs(eager);
        assertThat(names(carried.output()), equalTo(List.of("_doc", "first_name", "x")));
        assertThat(single(carried, EsRelation.class).output().getFirst(), equalTo(carried.output().getFirst()));
    }

    /** An aggregation builds each row from several documents. Its output is its own, so it drops {@code _doc}. */
    public void testAnAggregationDropsTheDoc() {
        LogicalPlan carried = PlanFetch.carryDocs(logicalPlan("FROM employees | STATS m = MAX(salary) BY hire_date | LIMIT 10", DISABLED));
        assertThat(names(carried.output()), equalTo(List.of("m", "hire_date")));
        assertThat(names(single(carried, EsRelation.class).output()), hasItem("_doc"));
    }

    /**
     * Each branch of a {@code FORK} reads a relation of its own, which produces a {@code _doc} of its own. The merge
     * lines the columns of its branches up by position, so it passes a {@code _doc} of its own on, which names the
     * document of each row whatever branch found it.
     */
    public void testEveryRelationProducesADocOfItsOwn() {
        String query = "FROM employees" + FORK_BRANCHES + " | SORT hire_date DESC | LIMIT 10 | KEEP first_name";
        LogicalPlan carried = PlanFetch.carryDocs(logicalPlan(query, DISABLED));
        List<Attribute> docs = carried.collect(EsRelation.class).stream().map(relation -> relation.output().getFirst()).toList();
        assertThat(names(docs), equalTo(List.of("_doc", "_doc")));
        assertThat(docs.getFirst().id(), not(equalTo(docs.getLast().id())));
        assertThat(names(carried.output()), equalTo(List.of("_doc", "first_name")));
        Attribute merged = carried.output().getFirst();
        assertThat(single(carried, Fork.class).output().getFirst(), equalTo(merged));
        assertThat(docs, not(hasItem(merged)));
    }

    /** A {@code FORK} drops {@code _doc} when a branch has none, like one that aggregates its rows. */
    public void testAForkDropsTheDocWhenABranchHasNone() {
        LogicalPlan carried = PlanFetch.carryDocs(logicalPlan(FORK_WITH_STATS, DISABLED));
        assertThat(names(carried.output()), equalTo(List.of("first_name", "hire_date")));
        assertThat(names(single(carried, Fork.class).output()), not(hasItem("_doc")));
    }

    /** A plan stays eager when no {@code _doc} reaches the cut, and the rule logs the command that drops it. */
    @TestLogging(value = "org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch.PlanFetch:DEBUG", reason = "asserts the DEBUG event")
    public void testLogsTheCommandThatDropsTheDoc() {
        MockLog.assertThatLogger(
            () -> assertEager(plan("FROM employees | STATS m = MAX(salary) BY hire_date | SORT m | LIMIT 10")),
            PlanFetch.class,
            new MockLog.SeenEventExpectation(
                "an aggregation",
                PlanFetch.class.getCanonicalName(),
                Level.DEBUG,
                "fetch phase not planned: [Aggregate] drops [_doc] before the cut"
            )
        );
        MockLog.assertThatLogger(
            () -> assertEager(plan(FORK_WITH_STATS)),
            PlanFetch.class,
            new MockLog.SeenEventExpectation(
                "a branch without documents",
                PlanFetch.class.getCanonicalName(),
                Level.DEBUG,
                "fetch phase not planned: [Fork] drops [_doc] before the cut"
            )
        );
    }

    /** A plan the rule declines is returned as it came in, so the query plans exactly as without the fetch phase. */
    public void testDeclinedPlansAreUntouched() {
        LogicalPlan eager = logicalPlan("FROM employees | STATS m = MAX(salary) BY hire_date | SORT m | LIMIT 10", DISABLED);
        assertThat(applyTo(eager), sameInstance(eager));
    }

    /** Running the rule on its own output changes nothing: a plan that already fetches is left as it is. */
    public void testRunningTwiceIsANoop() {
        LogicalPlan fetched = logicalPlan(BASIC, ALWAYS);
        assertThat(applyTo(fetched), sameInstance(fetched));
    }

    /**
     * Each branch sends the documents of its rows with the columns its cut reads. The fetch reads the {@code _doc} the
     * merge takes from every branch, and loads the other columns for the rows of the cut after the merge.
     */
    public void testForkFetchesTheColumnsOfTheCut() {
        assumeQuerySnapshot();
        PhysicalPlan plan = plan(
            "FROM employees" + FORK_BRANCHES + " | SORT hire_date DESC | LIMIT 10 | KEEP first_name, emp_no, hire_date"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), containsInAnyOrder("emp_no", "first_name"));
        MergeExec merge = as(as(fetch.child(), TopNExec.class).child(), MergeExec.class);
        assertThat(merge.output().getFirst(), equalTo(fetch.doc()));
        for (PhysicalPlan branch : merge.children()) {
            assertTrue(EsQueryExec.isDocAttribute(branch.output().getFirst()));
            assertThat(names(branch.output()), not(hasItem("first_name")));
        }
        List<ExchangeExec> exchanges = plan.collect(ExchangeExec.class);
        assertThat(exchanges, hasSize(2));
        for (ExchangeExec exchange : exchanges) {
            assertThat(names(exchange.output()), containsInAnyOrder("_doc", "hire_date"));
        }
    }

    /** {@code _source} is the same metadata in every branch, so the fetch loads it for the rows of the cut. */
    public void testForkFetchesTheSourceOfTheCut() {
        assumeQuerySnapshot();
        PhysicalPlan plan = plan("FROM employees METADATA _source" + FORK_BRANCHES + " | SORT hire_date DESC | LIMIT 10 | KEEP _source");
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("_source")));
        assertThat(fetch.fetchedAttributes().getFirst(), instanceOf(MetadataAttribute.class));
        for (ExchangeExec exchange : plan.collect(ExchangeExec.class)) {
            assertThat(names(exchange.output()), not(hasItem("_source")));
        }
    }

    /** The cut after the merge sorts on a column no branch cut reads, so every branch keeps sending it. */
    public void testAColumnTheCutAfterTheForkReadsStaysEager() {
        assumeQuerySnapshot();
        PhysicalPlan plan = plan("FROM employees" + FORK_BRANCHES + " | SORT emp_no | LIMIT 10 | KEEP first_name, emp_no, hire_date");
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("first_name")));
        for (ExchangeExec exchange : plan.collect(ExchangeExec.class)) {
            assertThat(names(exchange.output()), hasItem("emp_no"));
        }
    }

    /** A column a branch reads after its own cut must be there as a value, so every branch keeps sending it. */
    public void testAColumnABranchReadsAfterItsCutStaysEager() {
        assumeQuerySnapshot();
        PhysicalPlan plan = plan(
            "FROM employees"
                + " | FORK (SORT hire_date DESC | LIMIT 50 | WHERE first_name != \"x\") (SORT hire_date DESC | LIMIT 50)"
                + " | SORT hire_date DESC | LIMIT 10 | KEEP first_name, emp_no, hire_date"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("emp_no")));
        for (ExchangeExec exchange : plan.collect(ExchangeExec.class)) {
            assertThat(names(exchange.output()), hasItem("first_name"));
        }
    }

    /**
     * One branch computes a column of the same name after its cut, so the column isn't one field of the documents, and
     * every branch keeps sending it.
     */
    public void testAColumnOneBranchComputesStaysEager() {
        assumeQuerySnapshot();
        PhysicalPlan plan = plan(
            "FROM employees"
                + " | FORK (WHERE salary > 1000 | SORT hire_date DESC | LIMIT 50)"
                + " (WHERE languages > 2 | SORT hire_date DESC | LIMIT 50 | EVAL first_name = \"x\")"
                + " | SORT hire_date DESC | LIMIT 10 | KEEP first_name, emp_no, hire_date"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("emp_no")));
    }

    /** A filter between the merge and the cut after it reads a column before the fetch, so every branch keeps sending it. */
    public void testAColumnAFilterAfterTheForkReadsStaysEager() {
        assumeQuerySnapshot();
        PhysicalPlan plan = plan(
            "FROM employees" + FORK_BRANCHES + " | WHERE first_name != \"x\" | SORT hire_date DESC | LIMIT 10 | KEEP first_name, emp_no"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("emp_no")));
        for (ExchangeExec exchange : plan.collect(ExchangeExec.class)) {
            assertThat(names(exchange.output()), hasItem("first_name"));
        }
    }

    /**
     * Each branch renames a column after its cut. The projection that renames it reads it there, so every branch keeps
     * sending it.
     */
    public void testAColumnTheBranchesRenameAfterTheirCutsStaysEager() {
        assumeQuerySnapshot();
        PhysicalPlan plan = plan(
            "FROM employees"
                + " | FORK (SORT hire_date DESC | LIMIT 50 | RENAME first_name AS name)"
                + " (SORT hire_date DESC | LIMIT 50 | RENAME first_name AS name)"
                + " | SORT hire_date DESC | LIMIT 10 | KEEP name, emp_no, hire_date"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("emp_no")));
        for (ExchangeExec exchange : plan.collect(ExchangeExec.class)) {
            assertThat(names(exchange.output()), hasItem("first_name"));
        }
    }

    /** An aggregation after the cut of a {@code FORK} runs over the fetched rows, a command of one input like any other. */
    public void testAStatsAfterTheCutOfAForkReadsTheFetchedColumns() {
        assumeQuerySnapshot();
        PhysicalPlan plan = plan("FROM employees" + FORK_BRANCHES + " | SORT hire_date DESC | LIMIT 10 | STATS m = MAX(salary)");
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("salary")));
    }

    /**
     * Each branch picks its columns after its cut. A projection that only passes a column on doesn't read it, so the
     * branches stop sending it and the fetch loads it.
     */
    public void testABranchThatKeepsColumnsAfterItsCutSendsOnlyTheEagerOnes() {
        assumeQuerySnapshot();
        PhysicalPlan plan = plan(
            "FROM employees"
                + " | FORK (WHERE salary > 1000 | SORT hire_date DESC | LIMIT 50 | KEEP first_name, emp_no, hire_date)"
                + " (WHERE languages > 2 | SORT hire_date DESC | LIMIT 50 | KEEP first_name, emp_no, hire_date)"
                + " | SORT hire_date DESC | LIMIT 10"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), containsInAnyOrder("emp_no", "first_name"));
        List<ExchangeExec> exchanges = plan.collect(ExchangeExec.class);
        assertThat(exchanges, hasSize(2));
        for (ExchangeExec exchange : exchanges) {
            assertThat(names(exchange.output()), containsInAnyOrder("_doc", "hire_date"));
        }
    }

    /** Running the rule on the {@code FORK} it planned changes nothing: the fetch runs after the cut. */
    public void testRunningTwiceOnAForkIsANoop() {
        assumeQuerySnapshot();
        LogicalPlan fetched = logicalPlan(
            "FROM employees" + FORK_BRANCHES + " | SORT hire_date DESC | LIMIT 10 | KEEP first_name, emp_no, hire_date",
            ALWAYS
        );
        assertThat(fetched.collect(Fetch.class), hasSize(1));
        assertThat(applyTo(fetched), sameInstance(fetched));
    }

    /** The rows of the merge reach the result without a cut that drops some, so there is nothing to save. */
    public void testAForkWithoutACutAfterTheMergeStaysEager() {
        assumeQuerySnapshot();
        assertEager(plan("FROM employees" + FORK_BRANCHES + " | LIMIT 10 | KEEP first_name, hire_date"));
    }

    /** A branch without a cut doesn't keep the documents its data nodes read, so the plan stays eager. */
    public void testAForkBranchWithoutACutStaysEager() {
        assumeQuerySnapshot();
        assertEager(
            plan(
                "FROM employees"
                    + " | FORK (WHERE salary > 1000 | LIMIT 50) (WHERE languages > 2 | SORT hire_date DESC | LIMIT 50)"
                    + " | SORT hire_date DESC | LIMIT 10 | KEEP first_name, hire_date"
            )
        );
    }

    /** An aggregation before the cut of a branch builds each row from several documents, so the plan stays eager. */
    public void testAForkBranchWithStatsStaysEager() {
        assertEager(plan(FORK_WITH_STATS));
    }

    /**
     * With {@code AUTO}, a {@code FORK} whose fetch loads {@code _source} gets the fetch phase, also over one shard. The
     * data node cuts the rows of each branch, but only the coordinator drops the rows the cut after the merge doesn't keep.
     */
    public void testAutoFetchesAForkThatLoadsTheSourceOfOneShard() {
        assumeQuerySnapshot();
        String query = "FROM employees METADATA _source" + FORK_BRANCHES + " | SORT hire_date DESC | LIMIT 10 | KEEP first_name, _source";
        FetchExec fetch = single(plan(employeesWithShards(1), query, AUTO, configuration(Settings.EMPTY)), FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), containsInAnyOrder("first_name", "_source"));
    }

    /**
     * With {@code AUTO}, a {@code FUSE} whose fetch loads a {@code text} field gets the fetch phase. The round trip is paid
     * anyway, so the fetch loads the other columns too.
     */
    public void testAutoFetchesAFuseThatLoadsAText() {
        assumeQuerySnapshot();
        String query = "FROM books METADATA _id, _index, _score"
            + " | FORK (WHERE year > 1900 | SORT year DESC | LIMIT 50) (WHERE year < 2000 | SORT year DESC | LIMIT 50)"
            + " | FUSE | SORT _score DESC | LIMIT 10 | KEEP title, book_no, _score";
        FetchExec fetch = single(plan(books(), query, AUTO, configuration(Settings.EMPTY)), FetchExec.class);
        assertThat(namesAndTypes(fetch.fetchedAttributes()), containsInAnyOrder("title:TEXT", "book_no:KEYWORD"));
    }

    /**
     * With {@code AUTO}, a {@code FORK} whose fetch loads neither {@code _source} nor a {@code text} field saves too little
     * to pay for the round trip. The rule logs why at debug level.
     */
    @TestLogging(value = "org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch.PlanFetch:DEBUG", reason = "asserts the DEBUG event")
    public void testAutoKeepsAForkWithoutSourceOrTextEager() {
        assumeQuerySnapshot();
        String query = "FROM employees" + FORK_BRANCHES + " | SORT hire_date DESC | LIMIT 10 | KEEP first_name, emp_no, hire_date";
        MockLog.assertThatLogger(
            () -> assertEager(plan(query, AUTO)),
            PlanFetch.class,
            new MockLog.SeenEventExpectation(
                "no large column",
                PlanFetch.class.getCanonicalName(),
                Level.DEBUG,
                "fetch phase not planned: the fetch loads no [_source], [text] field or semantic chunks, so it saves too little to pay"
                    + " for its round trip"
            )
        );
        assertThat("the plan can use the fetch phase", plan(query, ALWAYS).collect(FetchExec.class), hasSize(1));
    }

    /**
     * With {@code AUTO}, the branches of a {@code FORK} must keep at least twice the rows of the cut after the merge, so
     * that the cut drops at least half of them. One row less keeps the plan eager.
     */
    @TestLogging(value = "org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch.PlanFetch:DEBUG", reason = "asserts the DEBUG event")
    public void testAutoNeedsBranchesThatKeepTwiceTheRowsOfTheCut() {
        assumeQuerySnapshot();
        String query = "FROM employees METADATA _source"
            + " | FORK (WHERE salary > 1000 | SORT hire_date DESC | LIMIT 10) (WHERE languages > 2 | SORT hire_date DESC | LIMIT %s)"
            + " | SORT hire_date DESC | LIMIT 10 | KEEP _source";
        String fewer = Strings.format(query, 9);
        MockLog.assertThatLogger(
            () -> assertEager(plan(fewer, AUTO)),
            PlanFetch.class,
            new MockLog.SeenEventExpectation(
                "few branch rows",
                PlanFetch.class.getCanonicalName(),
                Level.DEBUG,
                "fetch phase not planned: the branches of the [FORK] keep [19] rows, fewer than twice the [10] rows of the cut,"
                    + " so the fetch saves too little to pay for its round trip"
            )
        );
        assertThat("the plan can use the fetch phase", plan(fewer, ALWAYS).collect(FetchExec.class), hasSize(1));
        assertThat("twice is enough", plan(Strings.format(query, 10), AUTO).collect(FetchExec.class), hasSize(1));
    }

    /**
     * {@code TOP_SNIPPETS} chunks after {@code FUSE}: two branches over {@code semantic_chunks} that keep the given rows, a cut of
     * ten after {@code FUSE}, and the chunks of the winners.
     */
    private static final String CHUNKS_AFTER_FUSE = "FROM semantic_chunks METADATA _id, _index, _score"
        + " | FORK (WHERE title IS NOT NULL | SORT title | LIMIT %s) (WHERE title IS NULL | SORT title | LIMIT %s)"
        + " | FUSE | SORT _score DESC | LIMIT 10"
        + " | EVAL chunks = TOP_SNIPPETS(body, \"dragons\") | KEEP title, chunks";

    /**
     * The rule gives each branch a chunk column and {@code FUSE} keeps any value of it, so the fetch loads the chunks for the ten
     * winners under the id of that copy, which no relation declares. The branch roots, the {@code FORK} and the aggregation no
     * longer carry them, so no branch scores its rows.
     */
    public void testFuseFetchesTheChunksOfTheWinners() {
        assumeQuerySnapshot();
        assumeChunkColumns();
        LogicalPlan plan = semanticChunksPlan(Strings.format(CHUNKS_AFTER_FUSE, 50, 50), ALWAYS);

        List<Attribute> chunks = chunksOf(single(plan, Fetch.class));
        assertThat(chunks, hasSize(1));
        assertThat(chunks.getFirst().name(), equalTo("$$body$chunks$1"));
        for (EsRelation relation : plan.collect(EsRelation.class)) {
            assertThat(relation.output().stream().map(Attribute::id).toList(), not(hasItem(chunks.getFirst().id())));
        }
        Fork fork = single(plan, Fork.class);
        assertThat(names(fork.output()), everyItem(not(startsWith("$$"))));
        for (LogicalPlan branch : fork.children()) {
            assertThat(names(branch.output()), everyItem(not(startsWith("$$"))));
        }
        Aggregate fuse = single(plan, Aggregate.class);
        assertThat(names(fuse.output()), everyItem(not(startsWith("$$body"))));
    }

    /** With {@code AUTO}, a {@code FUSE} that fetches the chunks of a {@code semantic_text} field gets the fetch phase. */
    public void testAutoFetchesAFuseThatDefersSemanticChunks() {
        assumeQuerySnapshot();
        assumeChunkColumns();
        assertThat(chunksOf(single(semanticChunksPlan(Strings.format(CHUNKS_AFTER_FUSE, 50, 50), AUTO), Fetch.class)), hasSize(1));
    }

    /** The branches still have to keep twice the rows of the cut for {@code AUTO} to fetch the chunks. */
    public void testAutoKeepsAFuseWithChunksEagerWhenBranchesKeepFewRows() {
        assumeQuerySnapshot();
        assumeChunkColumns();
        String query = Strings.format(CHUNKS_AFTER_FUSE, 4, 5);
        assertThat(semanticChunksPlan(query, AUTO).collect(Fetch.class), empty());
        assertThat(chunksOf(single(semanticChunksPlan(query, ALWAYS), Fetch.class)), hasSize(1));
    }

    /**
     * The chunks of one field with two configs are two columns of the document: another number of chunks, query or tags gives
     * other values. A position whose branches hold such columns stays eager, and the other columns are still fetched.
     */
    public void testForkChunkColumnsWithAnotherConfigStayEager() {
        assumeQuerySnapshot();
        Fetch sameConfig = single(applyTo(forkOfChunks(3, 3)), Fetch.class);
        assertThat(names(sameConfig.fetchedAttributes()), equalTo(List.of("message", "$$body$chunks$1")));

        Fetch otherConfig = single(applyTo(forkOfChunks(3, 5)), Fetch.class);
        assertThat(names(otherConfig.fetchedAttributes()), equalTo(List.of("message")));
    }

    /**
     * A branch without {@code body} fills the chunk column with nulls once the branches are aligned, so the column is not one the
     * branches all defer. It stays eager, and {@code FUSE} keeps its copy.
     */
    public void testABranchThatNullFillsTheChunksKeepsThemEager() {
        assumeQuerySnapshot();
        assumeChunkColumns();
        LogicalPlan plan = semanticChunksPlan(
            "FROM semantic_chunks METADATA _id, _index, _score"
                + " | FORK (WHERE title IS NOT NULL | SORT title | LIMIT 50 | KEEP title, _id, _index, _score)"
                + " (WHERE title IS NULL | SORT title | LIMIT 50)"
                + " | FUSE | SORT _score DESC | LIMIT 10"
                + " | EVAL chunks = TOP_SNIPPETS(body, \"dragons\") | KEEP title, chunks",
            ALWAYS
        );
        assertChunksStayEager(plan);
    }

    /** A filter on the chunks between {@code FUSE} and the cut reads them before the fetch, so they stay eager. */
    public void testAChunkColumnReadBetweenFuseAndTheCutStaysEager() {
        assumeQuerySnapshot();
        assumeChunkColumns();
        LogicalPlan plan = semanticChunksPlan(
            "FROM semantic_chunks METADATA _id, _index, _score"
                + " | FORK (WHERE title IS NOT NULL | SORT title | LIMIT 50) (WHERE title IS NULL | SORT title | LIMIT 50)"
                + " | FUSE | EVAL chunks = TOP_SNIPPETS(body, \"dragons\") | WHERE MV_COUNT(chunks) > 0"
                + " | SORT _score DESC | LIMIT 10 | KEEP title, chunks",
            ALWAYS
        );
        assertChunksStayEager(plan);
    }

    private static void assertChunksStayEager(LogicalPlan plan) {
        for (Fetch fetch : plan.collect(Fetch.class)) {
            assertThat(chunksOf(fetch), empty());
        }
        Aggregate fuse = single(plan, Aggregate.class);
        assertThat("FUSE keeps its copy of the chunks", names(fuse.output()), hasItem("$$body$chunks$1"));
    }

    /**
     * A hand-built {@code FORK} of two branches whose chunk columns of {@code body} have the given number of chunks, and that
     * pass {@code message} and the sort key on. Each branch cuts its rows, and the cut after the merge returns
     * {@code message} and the chunks.
     */
    private static LogicalPlan forkOfChunks(int firstNumChunks, int secondNumChunks) {
        List<LogicalPlan> branches = new ArrayList<>();
        for (int numChunks : List.of(firstNumChunks, secondNumChunks)) {
            FieldAttribute message = field("message", DataType.KEYWORD);
            FieldAttribute sort = field("sort", DataType.LONG);
            EsField body = new EsField("body", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
            SemanticChunksEsField config = new SemanticChunksEsField(body, numChunks, true, null, "dragons", null, Source.EMPTY);
            FieldAttribute chunks = new FieldAttribute(Source.EMPTY, null, null, "$$body$chunks$1", config, true);
            EsRelation relation = relation(List.of(message, chunks, sort), Map.of("", List.of("idx")));
            branches.add(new Project(Source.EMPTY, topN(relation, sort), List.of(message, chunks, sort)));
        }
        Fork fork = new Fork(Source.EMPTY, branches, MergePlan.outputUnion(branches));
        List<Attribute> merged = fork.output();
        return new Project(Source.EMPTY, topN(fork, merged.get(2)), List.of(merged.get(0), merged.get(1)));
    }

    /**
     * Approximation checks the optimized plan again and fails on a {@link Fetch}, so an approximated plan stays eager.
     * The plan needs a {@code FORK}: approximation accepts no other cut before its {@code STATS}.
     */
    public void testAnApproximatedPlanStaysEager() {
        assumeQuerySnapshot();
        assumeTrue("needs approximation of a fork", EsqlCapabilities.Cap.APPROXIMATION_FORK.isEnabled());
        LogicalPlan plan = logicalPlan(
            "FROM employees" + FORK_BRANCHES + " | SORT hire_date DESC | LIMIT 10 | STATS s = SUM(salary)",
            DISABLED
        );
        ApproximationVerifier.QueryProperties properties = ApproximationVerifier.verifyPlan(plan, TransportVersion.current());
        assertThat("approximation accepts the plan", properties, notNullValue());
        LogicalPlan approximated = ApproximationPlan.get(plan, properties, ApproximationSettings.DEFAULT);
        assertThat(applyTo(approximated), sameInstance(approximated));
        assertThat("the plan can use the fetch phase", applyTo(plan).collect(Fetch.class), hasSize(1));
    }

    /**
     * {@code FUSE} keeps the {@code _doc} of the first row of each document instead of the {@code FIRST} of each column,
     * and the fetch loads those columns for the rows of the cut after it. Each branch sends the columns its cut and
     * {@code FUSE} read, and the query returns the columns it returns without the fetch.
     */
    public void testFuseFetchesTheColumnsOfTheWinners() {
        assumeQuerySnapshot();
        String query = "FROM employees METADATA _id, _index, _score"
            + FORK_BRANCHES
            + " | FUSE | SORT _score DESC | LIMIT 10 | KEEP first_name, emp_no, _score";
        PhysicalPlan plan = plan(query);
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), containsInAnyOrder("emp_no", "first_name"));
        AggregateExec fuse = as(as(fetch.child(), TopNExec.class).child(), AggregateExec.class);
        Alias firstDoc = as(fuse.aggregates().getFirst(), Alias.class);
        assertThat(firstDoc.child(), instanceOf(FirstDocId.class));
        assertThat(fetch.doc().id(), equalTo(firstDoc.id()));
        assertThat("the fetch replaces every FIRST", fuse.aggregates().stream().filter(PlanFetchTests::isFirst).toList(), empty());
        List<ExchangeExec> exchanges = plan.collect(ExchangeExec.class);
        assertThat(exchanges, hasSize(2));
        for (ExchangeExec exchange : exchanges) {
            assertThat(names(exchange.output()), containsInAnyOrder("_doc", "hire_date", "_id", "_index", "_score"));
        }
        assertThat(namesAndTypes(plan.output()), equalTo(namesAndTypes(plan(query, DISABLED).output())));
    }

    /** {@code _version} is the same metadata in every branch, so {@code FUSE} lets the fetch load it for the winners. */
    public void testFuseFetchesTheMetadataOfTheWinners() {
        assumeQuerySnapshot();
        PhysicalPlan plan = plan(
            "FROM employees METADATA _id, _index, _score, _version"
                + FORK_BRANCHES
                + " | FUSE | SORT _score DESC | LIMIT 10 | KEEP _version"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("_version")));
        assertThat(fetch.fetchedAttributes().getFirst(), instanceOf(MetadataAttribute.class));
        for (ExchangeExec exchange : plan.collect(ExchangeExec.class)) {
            assertThat(names(exchange.output()), not(hasItem("_version")));
        }
    }

    /**
     * The {@code FIRST} of a {@code text} field returns {@code keyword}. The fetch loads the text, and {@code TO_STRING}
     * passes its values on as the {@code keyword} column the query returns without the fetch.
     */
    public void testFuseFetchesATextFieldAsTheKeywordItsFirstReturns() {
        assumeQuerySnapshot();
        String query = "FROM books METADATA _id, _index, _score"
            + " | FORK (WHERE year > 1900 | SORT year DESC | LIMIT 50) (WHERE year < 2000 | SORT year DESC | LIMIT 50)"
            + " | FUSE | SORT _score DESC | LIMIT 10 | KEEP title, _score";
        PhysicalPlan plan = plan(books(), query);
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(namesAndTypes(fetch.fetchedAttributes()), equalTo(List.of("title:TEXT")));
        EvalExec relabeled = as(as(plan, ProjectExec.class).child(), EvalExec.class);
        assertThat(relabeled.child(), sameInstance(fetch));
        Alias title = as(relabeled.fields().getFirst(), Alias.class);
        assertThat(as(title.child(), ToString.class).field(), equalTo(fetch.fetchedAttributes().getFirst()));
        assertThat(namesAndTypes(plan.output()), equalTo(List.of("title:KEYWORD", "_score:DOUBLE")));
        assertThat(
            namesAndTypes(plan.output()),
            equalTo(namesAndTypes(plan(books(), query, DISABLED, configuration(Settings.EMPTY)).output()))
        );
    }

    /** The cut sorts on the {@code FIRST} that {@code FUSE} keeps of a column, so every branch keeps sending it. */
    public void testAColumnTheCutReadsAfterFuseStaysEager() {
        assumeQuerySnapshot();
        PhysicalPlan plan = plan(
            "FROM employees METADATA _id, _index, _score"
                + FORK_BRANCHES
                + " | FUSE | SORT first_name, _score DESC | LIMIT 10 | KEEP first_name, emp_no, _score"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("emp_no")));
        for (ExchangeExec exchange : plan.collect(ExchangeExec.class)) {
            assertThat(names(exchange.output()), hasItem("first_name"));
        }
    }

    /**
     * {@code FUSE} by another key can put several documents in a group, so its {@code FIRST} of a column isn't the value of
     * one document, and the plan stays eager.
     */
    public void testFuseByAnotherKeyKeepsThePlanEager() {
        assumeQuerySnapshot();
        assertEager(
            plan(
                "FROM employees METADATA _id, _index, _score"
                    + FORK_BRANCHES
                    + " | FUSE KEY BY first_name | SORT _score DESC | LIMIT 10 | KEEP first_name, emp_no, _score"
            )
        );
    }

    /**
     * {@code FUSE} by the document and another key gives a row a group per value of the key when it holds several, and
     * {@code FIRST_DOC_ID} takes one group per row. The plan stays eager.
     */
    public void testFuseByTheDocumentAndAnotherKeyKeepsThePlanEager() {
        assumeQuerySnapshot();
        assertEager(
            plan(
                "FROM employees METADATA _id, _index, _score"
                    + FORK_BRANCHES
                    + " | FUSE KEY BY _id, _index, first_name | SORT _score DESC | LIMIT 10 | KEEP first_name, emp_no, _score"
            )
        );
    }

    /** A second aggregation by the document after {@code FUSE} isn't one the fetch plans for, so the plan stays eager. */
    public void testASecondAggregationByDocumentKeepsThePlanEager() {
        assumeQuerySnapshot();
        assertEager(
            plan(
                "FROM employees METADATA _id, _index, _score"
                    + FORK_BRANCHES
                    + " | FUSE | STATS first_name = FIRST(first_name, null), s = MAX(_score) BY _id, _index"
                    + " | SORT s DESC | LIMIT 10 | KEEP first_name, s"
            )
        );
    }

    /**
     * An {@code EVAL} between {@code FUSE} and the cut runs on the coordinator. It keeps the column it reads, and the
     * fetch loads the others.
     */
    public void testAnEvalBetweenFuseAndTheCutKeepsTheColumnItReads() {
        assumeQuerySnapshot();
        String query = "FROM employees METADATA _id, _index, _score"
            + FORK_BRANCHES
            + " | FUSE | EVAL name = TO_UPPER(first_name), s = _score * 2"
            + " | SORT name, s DESC | LIMIT 10 | KEEP name, emp_no, salary, s";
        PhysicalPlan plan = plan(query);
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), containsInAnyOrder("emp_no", "salary"));
        for (ExchangeExec exchange : plan.collect(ExchangeExec.class)) {
            assertThat(names(exchange.output()), hasItem("first_name"));
            assertThat(names(exchange.output()), not(hasItem("salary")));
        }
        assertThat(namesAndTypes(plan.output()), equalTo(namesAndTypes(plan(query, DISABLED).output())));
    }

    /**
     * {@code STATS} by the document of the rows takes any value of one column, which the fetch loads, and the maximum
     * of another, which every branch keeps sending.
     */
    public void testAStatsByDocumentFetchesTheColumnsItTakesAnyValueOf() {
        assumeQuerySnapshot();
        PhysicalPlan plan = plan(
            "FROM employees METADATA _id, _index"
                + FORK_BRANCHES
                + " | STATS first_name = FIRST(first_name, null), salary = MAX(salary) BY _id, _index"
                + " | SORT salary DESC | LIMIT 10 | KEEP first_name, salary"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("first_name")));
        for (ExchangeExec exchange : plan.collect(ExchangeExec.class)) {
            assertThat(names(exchange.output()), hasItem("salary"));
            assertThat(names(exchange.output()), not(hasItem("first_name")));
        }
    }

    /**
     * A {@code STATS} by the document over a plain {@code FROM} isn't a cut the data nodes and the coordinator both
     * apply, so the plan stays eager even though the aggregation keeps the first {@code _doc} of each group.
     */
    public void testAStatsByDocumentWithoutAForkStaysEager() {
        assertEager(
            plan(
                "FROM employees METADATA _id, _index"
                    + " | STATS first_name = FIRST(first_name, null), salary = MAX(salary) BY _id, _index"
                    + " | SORT salary DESC | LIMIT 10 | KEEP first_name, salary"
            )
        );
    }

    /**
     * A {@code FIRST} with a filter of its own returns {@code null} for a document whose rows the filter drops, but the
     * fetch would load the value. Every branch keeps sending the column.
     */
    public void testAFirstWithAFilterOfItsOwnStaysEager() {
        assumeQuerySnapshot();
        assertEager(
            plan(
                "FROM employees METADATA _id, _index"
                    + FORK_BRANCHES
                    + " | STATS first_name = FIRST(first_name, null) WHERE salary > 2000, salary = MAX(salary) BY _id, _index"
                    + " | SORT salary DESC | LIMIT 10 | KEEP first_name, salary"
            )
        );
    }

    /** A column {@code FUSE} reads through two aggregates keeps crossing the exchanges, for the one that isn't a {@code FIRST}. */
    public void testAColumnAnotherAggregateReadsStaysEager() {
        assumeQuerySnapshot();
        PhysicalPlan plan = plan(
            "FROM employees METADATA _id, _index"
                + FORK_BRANCHES
                + " | STATS first_name = FIRST(first_name, null), n = COUNT(first_name), emp_no = FIRST(emp_no, null) BY _id, _index"
                + " | SORT n DESC | LIMIT 10 | KEEP first_name, emp_no, n"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("emp_no")));
    }

    /** A {@code FIRST} that sorts by another column takes the value of one row, not any row, so the column stays eager. */
    public void testAFirstWithASortStaysEager() {
        assumeQuerySnapshot();
        PhysicalPlan plan = plan(
            "FROM employees METADATA _id, _index"
                + FORK_BRANCHES
                + " | STATS first_name = FIRST(first_name, hire_date), emp_no = FIRST(emp_no, null), salary = MAX(salary) BY _id, _index"
                + " | SORT salary DESC | LIMIT 10 | KEEP first_name, emp_no, salary"
        );
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("emp_no")));
        for (ExchangeExec exchange : plan.collect(ExchangeExec.class)) {
            assertThat(names(exchange.output()), hasItem("first_name"));
        }
    }

    /**
     * The fetch loads a column under the id and the name of the {@code FIRST} it replaces, whatever the name of its field.
     * The query returns the names it returns without the fetch.
     */
    public void testAFirstUnderAnotherNameIsFetched() {
        assumeQuerySnapshot();
        String query = "FROM employees METADATA _id, _index"
            + FORK_BRANCHES
            + " | STATS name = FIRST(first_name, null), salary = MAX(salary) BY _id, _index"
            + " | SORT salary DESC | LIMIT 10 | KEEP name, salary";
        PhysicalPlan plan = plan(query);
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("name")));
        // the synthetic column still loads its own field
        assertThat(as(fetch.fetchedAttributes().getFirst(), FieldAttribute.class).fieldName().string(), equalTo("first_name"));
        assertThat(namesAndTypes(plan.output()), equalTo(List.of("name:KEYWORD", "salary:INTEGER")));
        assertThat(namesAndTypes(plan.output()), equalTo(namesAndTypes(plan(query, DISABLED).output())));
    }

    /**
     * The relabel of a fetched {@code text} column names its alias after the {@code FIRST} it replaces. A column the fetch
     * loads for another {@code FIRST} is known by the name of that {@code FIRST}, not by the name of its field, so the
     * alias must not hide it.
     */
    public void testARelabeledTextColumnDoesNotHideAFetchedColumnOfTheSameFieldName() {
        assumeQuerySnapshot();
        String query = "FROM books METADATA _id, _index"
            + " | FORK (WHERE year > 1900 | SORT year DESC | LIMIT 50) (WHERE year < 2000 | SORT year DESC | LIMIT 50)"
            + " | STATS book_no = FIRST(title, null), number = FIRST(book_no, null) BY _id, _index"
            + " | SORT _id | LIMIT 10 | KEEP book_no, number";
        PhysicalPlan plan = plan(books(), query);
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(namesAndTypes(fetch.fetchedAttributes()), containsInAnyOrder("book_no:TEXT", "number:KEYWORD"));
        assertThat(namesAndTypes(plan.output()), equalTo(List.of("book_no:KEYWORD", "number:KEYWORD")));
        assertThat(
            namesAndTypes(plan.output()),
            equalTo(namesAndTypes(plan(books(), query, DISABLED, configuration(Settings.EMPTY)).output()))
        );
    }

    /** A command after the cut that adds a column named like the field of a fetched {@code FIRST} must not hide that {@code FIRST}. */
    public void testAnEvalAfterTheCutDoesNotHideAFetchedColumnWithTheNameOfItsField() {
        assumeQuerySnapshot();
        String query = "FROM employees METADATA _id, _index"
            + FORK_BRANCHES
            + " | STATS name = FIRST(first_name, null), salary = MAX(salary) BY _id, _index"
            + " | SORT salary DESC | LIMIT 10 | EVAL first_name = TO_UPPER(name) | KEEP name, first_name, salary";
        PhysicalPlan plan = plan(query);
        single(plan, FetchExec.class);
        assertThat(namesAndTypes(plan.output()), equalTo(List.of("name:KEYWORD", "first_name:KEYWORD", "salary:INTEGER")));
        assertThat(namesAndTypes(plan.output()), equalTo(namesAndTypes(plan(query, DISABLED).output())));
    }

    /**
     * A {@code FIRST} named after a metadata column keeps its column eager. The fetched column would carry that name, and
     * the data node reads a field named {@code _timeseries} back as the time-series metadata instead of the field.
     */
    public void testAFirstNamedAfterAMetadataColumnStaysEager() {
        assumeQuerySnapshot();
        for (String name : List.of("_timeseries", "_version")) {
            String query = "FROM employees METADATA _id, _index"
                + FORK_BRANCHES
                + " | STATS "
                + name
                + " = FIRST(first_name, null), emp_no = FIRST(emp_no, null), salary = MAX(salary) BY _id, _index"
                + " | SORT salary DESC | LIMIT 10 | KEEP "
                + name
                + ", emp_no, salary";
            PhysicalPlan plan = plan(query);
            FetchExec fetch = single(plan, FetchExec.class);
            assertThat(name, names(fetch.fetchedAttributes()), equalTo(List.of("emp_no")));
            for (ExchangeExec exchange : plan.collect(ExchangeExec.class)) {
                assertThat(name, names(exchange.output()), hasItem("first_name"));
            }
            assertThat(name, namesAndTypes(plan.output()), equalTo(namesAndTypes(plan(query, DISABLED).output())));
        }
    }

    /**
     * {@code RERANK} writes its score under the id of an existing {@code double} column of that name, without reading it.
     * Between the merge and {@code FUSE} it runs before the fetch, so the fetch must not load the column over the score.
     */
    public void testARerankBetweenTheMergeAndFuseKeepsTheColumnItOverwrites() {
        assumeQuerySnapshot();
        String query = "FROM employees METADATA _id, _index, _score"
            + FORK_BRANCHES
            + " | RERANK rating = \"q\" ON first_name WITH { \"inference_id\" : \"reranking-inference-id\" }"
            + " | FUSE | SORT _score DESC | LIMIT 10 | KEEP rating, emp_no, _score";
        PhysicalPlan plan = plan(employeesWithRating(), query);
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("emp_no")));
        assertSameOutputWithoutTheFetch(plan, query);
    }

    /** {@code RERANK} between the merge and the cut, without {@code FUSE}, keeps the column it overwrites. */
    public void testARerankBetweenTheMergeAndTheCutKeepsTheColumnItOverwrites() {
        assumeQuerySnapshot();
        String query = "FROM employees"
            + FORK_BRANCHES
            + " | RERANK rating = \"q\" ON first_name WITH { \"inference_id\" : \"reranking-inference-id\" }"
            + " | SORT hire_date DESC | LIMIT 10 | KEEP rating, emp_no, hire_date";
        PhysicalPlan plan = plan(employeesWithRating(), query);
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("emp_no")));
        assertSameOutputWithoutTheFetch(plan, query);
    }

    /** {@code RERANK} between {@code FUSE} and the cut keeps the {@code FIRST} it overwrites. */
    public void testARerankBetweenFuseAndTheCutKeepsTheColumnItOverwrites() {
        assumeQuerySnapshot();
        String query = "FROM employees METADATA _id, _index, _score"
            + FORK_BRANCHES
            + " | FUSE | RERANK rating = \"q\" ON first_name WITH { \"inference_id\" : \"reranking-inference-id\" }"
            + " | SORT _score DESC | LIMIT 10 | KEEP rating, emp_no, _score";
        PhysicalPlan plan = plan(employeesWithRating(), query);
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("emp_no")));
        assertSameOutputWithoutTheFetch(plan, query);
    }

    /**
     * {@code RERANK} after the cut of one branch overwrites the column in that branch only. The fetch would load the
     * value of the document for its rows, so every branch keeps sending the column.
     */
    public void testARerankAfterTheCutOfABranchKeepsTheColumnItOverwrites() {
        assumeQuerySnapshot();
        String query = "FROM employees"
            + " | FORK (WHERE salary > 1000 | SORT hire_date DESC | LIMIT 50"
            + " | RERANK rating = \"q\" ON first_name WITH { \"inference_id\" : \"reranking-inference-id\" })"
            + " (WHERE languages > 2 | SORT hire_date DESC | LIMIT 50)"
            + " | SORT hire_date DESC | LIMIT 10 | KEEP rating, emp_no, hire_date";
        PhysicalPlan plan = plan(employeesWithRating(), query);
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("emp_no")));
        for (ExchangeExec exchange : plan.collect(ExchangeExec.class)) {
            assertThat(names(exchange.output()), hasItem("rating"));
        }
        assertSameOutputWithoutTheFetch(plan, query);
    }

    /**
     * After the cut of a plan without {@code FORK}, {@code RERANK} runs over the rows the fetch completed, so it
     * overwrites the loaded column as it overwrites the eager one.
     */
    public void testARerankAfterTheCutRunsAfterTheFetch() {
        PhysicalPlan plan = plan(
            employeesWithRating(),
            "FROM employees | SORT hire_date DESC | LIMIT 10"
                + " | RERANK rating = \"q\" ON first_name WITH { \"inference_id\" : \"reranking-inference-id\" }"
                + " | KEEP rating, hire_date"
        );
        RerankExec rerank = single(plan, RerankExec.class);
        assertThat(rerank.collect(FetchExec.class), hasSize(1));
    }

    /**
     * {@code FUSE} by a key computed from {@code _index} can put several documents in a group, so the aggregation keeps
     * no {@code _doc} and the plan stays eager. The {@code EVAL} between the merge and {@code FUSE} keeps each row tied to
     * its document, so only the key decides.
     */
    public void testFuseByAComputedKeyKeepsNoDoc() {
        assumeQuerySnapshot();
        String query = "FROM employees METADATA _id, _index, _score"
            + FORK_BRANCHES
            + " | EVAL idx = CONCAT(_index, \"-copy\") | FUSE KEY BY _id, idx | SORT _score DESC | LIMIT 10 | KEEP first_name, _score";
        LogicalPlan carried = PlanFetch.carryDocs(logicalPlan(query, DISABLED));
        assertThat(names(single(carried, Aggregate.class).output()), not(hasItem("_doc")));
        assertEager(plan(query));
    }

    /**
     * A renamed {@code _index} still names the index of each document, so the aggregation of {@code FUSE} by it keeps
     * the first {@code _doc} of each group. The projection that renames it runs between the merge and the cut and passes
     * {@code first_name} on, so that column stays eager, and with it the whole plan.
     */
    public void testFuseByARenamedIndexKeepsTheFirstDoc() {
        assumeQuerySnapshot();
        String query = "FROM employees METADATA _id, _index, _score"
            + FORK_BRANCHES
            + " | RENAME _index AS idx | FUSE KEY BY _id, idx | SORT _score DESC | LIMIT 10 | KEEP first_name, _score";
        LogicalPlan carried = PlanFetch.carryDocs(logicalPlan(query, DISABLED));
        assertThat(names(single(carried, Aggregate.class).output()).getFirst(), equalTo("_doc"));
        assertEager(plan(query));
    }

    /** Running the rule on the {@code FUSE} it planned changes nothing: the fetch runs after the cut. */
    public void testRunningTwiceOnAFuseIsANoop() {
        assumeQuerySnapshot();
        LogicalPlan fetched = logicalPlan(
            "FROM employees METADATA _id, _index, _score"
                + FORK_BRANCHES
                + " | FUSE | SORT _score DESC | LIMIT 10 | KEEP first_name, _score",
            ALWAYS
        );
        assertThat(fetched.collect(Fetch.class), hasSize(1));
        assertThat(applyTo(fetched), sameInstance(fetched));
    }

    /** One fetch loads the documents of every branch, so the branches must read the same indices. */
    public void testAForkOverOtherIndicesStaysEager() {
        assumeQuerySnapshot();
        Attribute firstName = field("first_name", DataType.KEYWORD);
        Attribute sort = field("sort", DataType.LONG);
        List<Attribute> output = List.of(firstName, sort);
        LogicalPlan plan = forkPlan(
            firstName,
            sort,
            List.of(relation("idx", output, Map.of("", List.of("idx"))), relation("other", output, Map.of("", List.of("other"))))
        );
        assertThat(applyTo(plan), sameInstance(plan));
        LogicalPlan sameIndices = forkPlan(
            firstName,
            sort,
            List.of(relation("idx", output, Map.of("", List.of("idx"))), relation("idx", output, Map.of("", List.of("idx"))))
        );
        assertThat("the same branches over one index get the fetch phase", applyTo(sameIndices).collect(Fetch.class), hasSize(1));
    }

    /** The branches of a {@code FORK} may read remote clusters, if every branch reads the same ones. */
    public void testAForkOverARemoteClusterFetches() {
        assumeQuerySnapshot();
        Attribute firstName = field("first_name", DataType.KEYWORD);
        Attribute sort = field("sort", DataType.LONG);
        List<Attribute> output = List.of(firstName, sort);
        EsRelation both = relation("idx", output, Map.of("", List.of("idx"), "remote", List.of("idx")));
        Fetch fetch = single(applyTo(forkPlan(firstName, sort, List.of(both, both))), Fetch.class);
        assertThat(fetch.originalIndices().keySet(), containsInAnyOrder("", "remote"));

        EsRelation remoteOnly = relation("idx", output, Map.of("remote", List.of("idx")));
        LogicalPlan otherClusters = forkPlan(firstName, sort, List.of(both, remoteOnly));
        assertThat(applyTo(otherClusters), sameInstance(otherClusters));
    }

    /** An aggregation before the cut builds each row from several documents, so no row has one {@code _doc}. */
    public void testAggregationBeforeTheCutKeepsThePlanEager() {
        assertEager(plan("FROM employees | STATS m = MAX(salary) BY hire_date | SORT m | LIMIT 10"));
    }

    /** Commands after the cut run on the coordinator over the rows the fetch completed, so they read fetched columns. */
    public void testStatsAfterTheCutReadsTheFetchedColumns() {
        PhysicalPlan plan = plan("FROM employees | SORT hire_date | LIMIT 10 | STATS m = MAX(salary)");
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("salary")));
        assertThat(names(fetch.child().output()), equalTo(List.of("_doc", "hire_date")));
    }

    /**
     * The fetch runs after the cut closest to the relation. A second cut after it runs on the coordinator over the fetched
     * rows, so its sort key is fetched too.
     */
    public void testASecondCutRunsAfterTheFetch() {
        PhysicalPlan plan = plan("FROM employees | SORT salary | LIMIT 100 | SORT hire_date | LIMIT 10 | KEEP first_name, hire_date");
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("first_name", "hire_date")));
        assertThat(names(fetch.child().output()), equalTo(List.of("_doc", "salary")));
    }

    /**
     * {@code MV_EXPAND} before the cut repeats a row for each value, and every copy keeps the {@code _doc} of its
     * document. The expanded column is computed on the data node, so it crosses the exchange as a value.
     */
    public void testMvExpandBeforeTheCut() {
        PhysicalPlan plan = plan("FROM employees | MV_EXPAND languages | SORT hire_date | LIMIT 10 | KEEP first_name, languages");
        FetchExec fetch = single(plan, FetchExec.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("first_name")));
        assertThat(names(fetch.child().output()), equalTo(List.of("_doc", "hire_date", "languages")));
    }

    /**
     * A command before the cut runs on the data nodes. One that only runs on the coordinator splits the plan below the
     * cut, so the plan stays eager.
     */
    public void testCoordinatorCommandBeforeTheCutKeepsThePlanEager() {
        Attribute firstName = field("first_name", DataType.KEYWORD);
        Attribute lastName = field("last_name", DataType.KEYWORD);
        Attribute sort = field("sort", DataType.LONG);
        EsRelation relation = relation(List.of(firstName, lastName, sort), Map.of("", List.of("idx")));
        for (Enrich.Mode mode : Enrich.Mode.values()) {
            Enrich enrich = enrich(relation, mode, firstName);
            LogicalPlan plan = new Project(Source.EMPTY, topN(enrich, sort), List.of(lastName, enrich.output().getLast()));
            LogicalPlan rewritten = applyTo(plan);
            if (mode == Enrich.Mode.COORDINATOR) {
                assertThat(rewritten, sameInstance(plan));
            } else {
                assertThat(mode.toString(), names(single(rewritten, Fetch.class).fetchedAttributes()), equalTo(List.of("last_name")));
            }
        }
    }

    /** A command after the cut runs on the coordinator. One that only runs on the data nodes keeps the plan eager. */
    public void testRemoteCommandAfterTheCutKeepsThePlanEager() {
        Attribute firstName = field("first_name", DataType.KEYWORD);
        Attribute lastName = field("last_name", DataType.KEYWORD);
        Attribute sort = field("sort", DataType.LONG);
        EsRelation relation = relation(List.of(firstName, lastName, sort), Map.of("", List.of("idx")));
        for (Enrich.Mode mode : Enrich.Mode.values()) {
            Enrich enrich = enrich(topN(relation, sort), mode, firstName);
            LogicalPlan plan = new Project(Source.EMPTY, enrich, List.of(lastName, enrich.output().getLast()));
            LogicalPlan rewritten = applyTo(plan);
            if (mode == Enrich.Mode.REMOTE) {
                assertThat(rewritten, sameInstance(plan));
            } else {
                assertThat(mode.toString(), single(rewritten, Fetch.class).fetchedAttributes(), equalTo(List.of(firstName, lastName)));
            }
        }
    }

    public void testNoExchange() {
        assertEager(plan("ROW x = 1"));
        assertWarnings(DEFAULT_LIMIT_WARNING);
    }

    /**
     * The rule names the document column {@code _doc}, so a query that names a column {@code _doc} keeps the plan eager
     * instead of failing on the duplicate name, wherever the query defines it.
     */
    public void testAColumnNamedDocKeepsThePlanEager() {
        assertEager(
            plan("FROM employees METADATA _source | EVAL _doc = emp_no | SORT hire_date | LIMIT 10 | KEEP first_name, _doc, _source")
        );
        assertEager(
            plan("FROM employees METADATA _source | SORT hire_date | LIMIT 10 | EVAL _doc = emp_no | KEEP first_name, _doc, _source")
        );
    }

    public void testNothingToDefer() {
        assertEager(plan("FROM employees | SORT hire_date | LIMIT 10 | KEEP hire_date"));
    }

    /**
     * A field that may be unmapped is read through a rule that runs on the data node and that the fetch side does not
     * run, so it keeps crossing the exchange while the other columns are fetched.
     */
    public void testPotentiallyUnmappedFieldStaysEager() {
        Attribute unmapped = new FieldAttribute(Source.EMPTY, "unmapped_kw", new PotentiallyUnmappedKeywordEsField("unmapped_kw"));
        Attribute mapped = field("first_name", DataType.KEYWORD);
        LogicalPlan rewritten = applyTo(topNPlan(List.of(mapped, unmapped), Map.of("", List.of("idx"))));
        Fetch fetch = single(rewritten, Fetch.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("first_name")));
        assertThat(names(fetch.child().output()), equalTo(List.of("_doc", "unmapped_kw", "sort")));
    }

    /**
     * A fetch from a remote cluster carries the index expressions of every cluster it reads. A cluster without a matching index
     * has no document to fetch.
     */
    public void testFetchesFromRemoteClusters() {
        assumeQuerySnapshot();
        Map<String, List<String>> concreteIndices = Map.of("", List.of("idx"), "remote", List.of("idx"), "empty", List.of());
        LogicalPlan plan = applyTo(topNPlan(List.of(field("first_name", DataType.KEYWORD)), concreteIndices));
        Fetch fetch = single(plan, Fetch.class);
        assertThat(names(fetch.fetchedAttributes()), equalTo(List.of("first_name")));
        assertThat(fetch.originalIndices(), equalTo(Map.of("", List.of("idx"), "remote", List.of("idx"))));
        assertTrue("the documents name the readers of the snapshot", QuerySnapshots.needed(plan, TransportVersion.current()));
    }

    /**
     * Every node of every cluster takes part in a fetch across clusters. One that is too old keeps the plan eager. A fetch from
     * the local cluster doesn't need the newer version.
     */
    public void testAFetchFromARemoteClusterNeedsEveryNodeToSupportIt() {
        assumeQuerySnapshot();
        List<Attribute> returned = List.of(field("first_name", DataType.KEYWORD));
        TransportVersion tooOld = TransportVersionUtils.getPreviousVersion(PlanFetch.REMOTE_MINIMUM);
        LogicalPlan remote = topNPlan(returned, Map.of("remote", List.of("idx")));
        assertThat(applyTo(remote, ALWAYS, tooOld), sameInstance(remote));
        assertThat(applyTo(remote, ALWAYS, PlanFetch.REMOTE_MINIMUM).collect(Fetch.class), hasSize(1));
        LogicalPlan local = topNPlan(returned, Map.of("", List.of("idx")));
        assertThat(applyTo(local, ALWAYS, tooOld).collect(Fetch.class), hasSize(1));
    }

    /** Only a query that can fetch from a remote cluster pays for the names its snapshot opens on. */
    public void testOnlyThePragmaMayFetchFromARemoteCluster() {
        assumeQuerySnapshot();
        for (String from : List.of("remote:idx", "idx,remote:idx", "*:idx", "(FROM idx), (FROM remote:idx)")) {
            LogicalPlan query = TEST_PARSER.parseQuery("FROM " + from + " | SORT a | LIMIT 10");
            assertTrue(from, PlanFetch.mayFetchFromARemoteCluster(query, randomFrom(FetchPhaseMode.values()), true));
            assertFalse(from, PlanFetch.mayFetchFromARemoteCluster(query, randomFrom(FetchPhaseMode.values()), false));
            assertFalse(from, PlanFetch.mayFetchFromARemoteCluster(query, FetchPhaseMode.AUTO, null));
        }
        LogicalPlan local = TEST_PARSER.parseQuery("FROM idx | SORT a | LIMIT 10");
        assertFalse(PlanFetch.mayFetchFromARemoteCluster(local, FetchPhaseMode.ALWAYS, true));
    }

    /** With {@code AUTO}, a query across clusters stays eager, also one that loads {@code _source}. */
    public void testAutoKeepsARemoteClusterEager() {
        assumeQuerySnapshot();
        Attribute source = new MetadataAttribute(Source.EMPTY, "_source", DataType.SOURCE, false);
        LogicalPlan remote = topNPlan(List.of(source), Map.of("", List.of("idx"), "remote", List.of("idx")));
        assertThat(applyTo(remote, AUTO, TransportVersion.current()), sameInstance(remote));
        assertThat("the plan can use the fetch phase", applyTo(remote).collect(Fetch.class), hasSize(1));
    }

    /** With {@code AUTO}, a {@code FORK} across clusters stays eager, also one that gets the fetch phase over local indices. */
    public void testAutoKeepsAForkOverARemoteClusterEager() {
        assumeQuerySnapshot();
        Attribute text = field("title", DataType.TEXT);
        Attribute sort = field("sort", DataType.LONG);
        List<Attribute> output = List.of(text, sort);
        EsRelation local = relation("idx", output, Map.of("", List.of("idx")));
        LogicalPlan localFork = forkPlan(text, sort, List.of(local, local));
        assertThat(applyTo(localFork, AUTO, TransportVersion.current()).collect(Fetch.class), hasSize(1));

        EsRelation both = relation("idx", output, Map.of("", List.of("idx"), "remote", List.of("idx")));
        LogicalPlan remoteFork = forkPlan(text, sort, List.of(both, both));
        assertThat(applyTo(remoteFork, AUTO, TransportVersion.current()), sameInstance(remoteFork));
    }

    /** A local TopN only cuts the rows of one node, so it doesn't pick the global winners the fetch loads. */
    public void testLocalTopNIsNotACut() {
        LogicalPlan plan = topNPlan(List.of(field("first_name", DataType.KEYWORD)), Map.of("", List.of("idx")));
        LogicalPlan localCut = plan.transformDown(TopN.class, topN -> topN.withLocal(true));
        assertThat(applyTo(localCut), sameInstance(localCut));
        assertThat("the same plan with a pipeline breaking cut gets the fetch phase", applyTo(plan).collect(Fetch.class), hasSize(1));
    }

    /**
     * A plan the rule declines logs why at debug level, so a query that keeps loading every column eagerly can be
     * explained from the logs.
     */
    @TestLogging(value = "org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch.PlanFetch:DEBUG", reason = "asserts the DEBUG event")
    public void testLogsWhyItDoesNotPlanTheFetchPhase() {
        MockLog.assertThatLogger(
            () -> assertEager(plan("FROM employees | SORT hire_date | LIMIT 10 | KEEP hire_date")),
            PlanFetch.class,
            new MockLog.SeenEventExpectation(
                "declined",
                PlanFetch.class.getCanonicalName(),
                Level.DEBUG,
                "fetch phase not planned: the cut reads every column, or the others cannot be fetched"
            )
        );
    }

    /** Without the pragma, the mode of the cluster decides. */
    public void testTheClusterModeDecidesWithoutThePragma() {
        for (FetchPhaseMode clusterMode : List.of(FetchPhaseMode.DISABLED, FetchPhaseMode.AUTO, FetchPhaseMode.ALWAYS)) {
            assertThat(PlanFetch.mode(clusterMode, null), equalTo(clusterMode));
        }
    }

    /** The pragma forces the fetch on every plan that can use it, or turns it off, whatever the mode of the cluster. */
    public void testThePragmaOverridesTheClusterMode() {
        for (FetchPhaseMode clusterMode : List.of(FetchPhaseMode.DISABLED, FetchPhaseMode.AUTO, FetchPhaseMode.ALWAYS)) {
            assertThat(PlanFetch.mode(clusterMode, true), equalTo(FetchPhaseMode.ALWAYS));
            assertThat(PlanFetch.mode(clusterMode, false), equalTo(FetchPhaseMode.DISABLED));
        }
    }

    /** The rule reads the pragma from the configuration of the query. */
    public void testReadsThePragmaOfTheQuery() {
        Configuration fetchPhase = configuration(Settings.builder().put(QueryPragmas.FETCH_PHASE.getKey(), true).build());
        assertThat(plan(BASIC, DISABLED, fetchPhase, TransportVersion.current()).collect(FetchExec.class), hasSize(1));
    }

    /**
     * A cluster with a node that can't read the fetch requests loads every column eagerly instead of failing, also when
     * the query asks for the fetch phase. The rule logs why at debug level.
     */
    @TestLogging(value = "org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch.PlanFetch:DEBUG", reason = "asserts the DEBUG event")
    public void testAClusterWithAnOldNodeStaysEager() {
        Configuration fetchPhase = configuration(Settings.builder().put(QueryPragmas.FETCH_PHASE.getKey(), true).build());
        TransportVersion old = TransportVersionUtils.getPreviousVersion(PlanFetch.PLANNER_MINIMUM);
        MockLog.assertThatLogger(
            () -> assertEager(plan(BASIC, DISABLED, fetchPhase, old)),
            PlanFetch.class,
            new MockLog.SeenEventExpectation(
                "an old node",
                PlanFetch.class.getCanonicalName(),
                Level.DEBUG,
                "fetch phase not planned: a node of the cluster can't read fetch requests"
            )
        );
        assertEager(plan(BASIC, ALWAYS, configuration(Settings.EMPTY), old));
        assertThat(plan(BASIC, ALWAYS, configuration(Settings.EMPTY), PlanFetch.PLANNER_MINIMUM).collect(FetchExec.class), hasSize(1));
    }

    /**
     * The fetch of a {@code FORK} reads the readers of the query's snapshot, so a cluster with a node that can't take one
     * keeps the {@code FORK} eager. The rule logs why at debug level.
     */
    @TestLogging(value = "org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch.PlanFetch:DEBUG", reason = "asserts the DEBUG event")
    public void testAForkInAClusterThatCantReadASnapshotStaysEager() {
        assumeQuerySnapshot();
        String query = "FROM employees" + FORK_BRANCHES + " | SORT hire_date DESC | LIMIT 10 | KEEP first_name, emp_no, hire_date";
        Configuration configuration = configuration(Settings.EMPTY);
        TransportVersion noSnapshot = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_query_snapshot"));
        MockLog.assertThatLogger(
            () -> assertEager(plan(query, ALWAYS, configuration, noSnapshot)),
            PlanFetch.class,
            new MockLog.SeenEventExpectation(
                "no snapshot",
                PlanFetch.class.getCanonicalName(),
                Level.DEBUG,
                "fetch phase not planned: the fetch of a [FORK] needs a snapshot, which the query can't take"
            )
        );
        TransportVersion noFetchOnSnapshot = TransportVersionUtils.getPreviousVersion(PlanFetch.SNAPSHOT_MINIMUM);
        MockLog.assertThatLogger(
            () -> assertEager(plan(query, ALWAYS, configuration, noFetchOnSnapshot)),
            PlanFetch.class,
            new MockLog.SeenEventExpectation(
                "no fetch on the snapshot",
                PlanFetch.class.getCanonicalName(),
                Level.DEBUG,
                "fetch phase not planned: a node of the cluster can't fetch from the query's snapshot"
            )
        );
        assertThat(plan(query, ALWAYS, configuration, PlanFetch.SNAPSHOT_MINIMUM).collect(FetchExec.class), hasSize(1));
    }

    /** A {@code FORK} that fetches takes the query's snapshot. The fetch after a plain {@code TopN} doesn't. */
    public void testAForkThatFetchesNeedsASnapshot() {
        assumeQuerySnapshot();
        String query = "FROM employees" + FORK_BRANCHES + " | SORT hire_date DESC | LIMIT 10 | KEEP first_name, emp_no, hire_date";
        LogicalPlan fetched = logicalPlan(query, ALWAYS);
        assertThat(fetched.collect(Fetch.class), hasSize(1));
        assertTrue(QuerySnapshots.needed(fetched, TransportVersion.current()));
        LogicalPlan topN = logicalPlan(BASIC, ALWAYS);
        assertThat(topN.collect(Fetch.class), hasSize(1));
        assertFalse("the fetch after a plain TopN keeps its own contexts", QuerySnapshots.needed(topN, TransportVersion.current()));
    }

    private static void assumeChunkColumns() {
        assumeTrue("semantic chunks columns are snapshot-only", TopSnippets.TYPE_OPTION_ENABLED);
    }

    /** The chunk columns {@code fetch} loads. */
    private static List<Attribute> chunksOf(Fetch fetch) {
        return fetch.fetchedAttributes()
            .stream()
            .filter(a -> a instanceof FieldAttribute f && f.field() instanceof SemanticChunksEsField)
            .toList();
    }

    /** {@code semantic_chunks}, where {@code body} is {@code semantic_text} and {@code title} is {@code keyword}, on one local shard. */
    private static LogicalPlan semanticChunksPlan(String query, EsqlFlags flags) {
        TestAnalyzer analyzer = EsqlTestUtils.analyzer()
            .addIndex(AnalyzerTestUtils.loadMappingWithSemanticText("mapping-semantic_chunks.json", "semantic_chunks"))
            .minimumTransportVersion(TransportVersion.current());
        return new TestPlannerOptimizer(configuration(Settings.EMPTY), analyzer.buildAnalyzer(), flags).logicalPlan(query);
    }

    /** The fetch of a {@code FORK} reads the query's snapshot, which exists only behind its feature flag. */
    private static void assumeQuerySnapshot() {
        assumeTrue("the fetch of a FORK reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
    }

    private static void assertEager(PhysicalPlan plan) {
        assertThat(plan.collect(FetchExec.class), empty());
    }

    private static PhysicalPlan plan(String query) {
        return plan(query, ALWAYS);
    }

    private static PhysicalPlan plan(String query, EsqlFlags flags) {
        return plan(query, flags, configuration(Settings.EMPTY), TransportVersion.current());
    }

    private static PhysicalPlan plan(String query, EsqlFlags flags, Configuration configuration, TransportVersion minimumVersion) {
        return plan(employees(minimumVersion), query, flags, configuration);
    }

    private static LogicalPlan logicalPlan(String query, EsqlFlags flags) {
        Configuration configuration = configuration(Settings.EMPTY);
        return new TestPlannerOptimizer(configuration, employees(TransportVersion.current()).buildAnalyzer(), flags).logicalPlan(query);
    }

    /**
     * {@code employees}, a local index of the same name. A query that reads it can take a snapshot, which the fetch of a
     * {@code FORK} reads.
     */
    private static TestAnalyzer employees(TransportVersion minimumVersion) {
        return employees(0, minimumVersion);
    }

    /** {@code employees} with a known number of shards. The other analyzers report 0, an unknown count. */
    private static TestAnalyzer employeesWithShards(int shards) {
        return employees(shards, TransportVersion.current());
    }

    private static TestAnalyzer employees(int shards, TransportVersion minimumVersion) {
        IndexProperties properties = new IndexProperties(IndexMode.STANDARD, shards, IndexVersion.current().id(), null);
        Map<String, List<String>> indices = Map.of("", List.of("employees"));
        return EsqlTestUtils.analyzer()
            .addIndex(new EsIndex("employees", mapping(), Map.of("employees", properties), indices, indices))
            .minimumTransportVersion(minimumVersion);
    }

    private static PhysicalPlan plan(TestAnalyzer analyzer, String query) {
        return plan(analyzer, query, ALWAYS, configuration(Settings.EMPTY));
    }

    private static PhysicalPlan plan(TestAnalyzer analyzer, String query, EsqlFlags flags, Configuration configuration) {
        TestPlannerOptimizer optimizer = new TestPlannerOptimizer(configuration, analyzer.buildAnalyzer(), flags);
        return optimizer.distributedPlan(query);
    }

    /**
     * {@code books}, a local index of the same name with a {@code title} text field analyzed with {@code standard}. A
     * query that reads it can take a snapshot, which the fetch of a {@code FORK} reads.
     */
    private static TestAnalyzer books() {
        Map<String, EsField> mapping = Map.of(
            "book_no",
            new KeywordEsField("book_no", Map.of(), true, 32766, false, false, EsField.TimeSeriesFieldType.NONE),
            "title",
            new TextEsField(
                "title",
                Map.of(),
                false,
                false,
                EsField.TimeSeriesFieldType.NONE,
                "standard",
                TextEsField.DEFAULT_POSITION_INCREMENT_GAP,
                TextEsField.UnknownAnalyzer.NONE,
                null
            ),
            "year",
            new EsField("year", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        IndexProperties properties = new IndexProperties(IndexMode.STANDARD, 0, IndexVersion.current().id(), null);
        Map<String, List<String>> indices = Map.of("", List.of("books"));
        return EsqlTestUtils.analyzer()
            .addIndex(new EsIndex("books", mapping, Map.of("books", properties), indices, indices))
            .minimumTransportVersion(TransportVersion.current());
    }

    /**
     * {@code employees} with a {@code double} field {@code rating}, and a rerank endpoint. {@code RERANK rating = ...} writes
     * its score under the id of that field.
     */
    private static TestAnalyzer employeesWithRating() {
        Map<String, EsField> mapping = new HashMap<>(mapping());
        mapping.put("rating", new EsField("rating", DataType.DOUBLE, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
        IndexProperties properties = new IndexProperties(IndexMode.STANDARD, 0, IndexVersion.current().id(), null);
        Map<String, List<String>> indices = Map.of("", List.of("employees"));
        return EsqlTestUtils.analyzer()
            .addIndex(new EsIndex("employees", mapping, Map.of("employees", properties), indices, indices))
            .addInferenceResolution("reranking-inference-id", TaskType.RERANK)
            .minimumTransportVersion(TransportVersion.current());
    }

    /** The query returns the columns and types it returns without the fetch. */
    private static void assertSameOutputWithoutTheFetch(PhysicalPlan plan, String query) {
        PhysicalPlan eager = plan(employeesWithRating(), query, DISABLED, configuration(Settings.EMPTY));
        assertEager(eager);
        assertThat(namesAndTypes(plan.output()), equalTo(namesAndTypes(eager.output())));
    }

    private static Map<String, EsField> mapping() {
        return Map.of(
            "emp_no",
            new EsField("emp_no", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
            "first_name",
            new KeywordEsField("first_name", Map.of(), true, 32766, false, false, EsField.TimeSeriesFieldType.NONE),
            "hire_date",
            new EsField("hire_date", DataType.DATETIME, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
            "languages",
            new EsField("languages", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
            "salary",
            new EsField("salary", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
    }

    private static Configuration configuration(Settings pragmas) {
        return EsqlTestUtils.configuration(new QueryPragmas(pragmas));
    }

    private static <T extends PhysicalPlan> T single(PhysicalPlan plan, Class<T> type) {
        List<T> found = plan.collect(type);
        assertThat(plan.toString(), found, hasSize(1));
        return found.getFirst();
    }

    private static <T extends LogicalPlan> T single(LogicalPlan plan, Class<T> type) {
        List<T> found = plan.collect(type);
        assertThat(plan.toString(), found, hasSize(1));
        return found.getFirst();
    }

    /** The projection the rule puts between the fetch and the cut, so the fetched columns don't cross the exchange. */
    private static ProjectExec narrowed(FetchExec fetch) {
        return as(fetch.child(), ProjectExec.class);
    }

    private static <T> T as(Object value, Class<T> type) {
        assertThat(value, instanceOf(type));
        return type.cast(value);
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    private static List<String> namesAndTypes(List<Attribute> attributes) {
        return attributes.stream().map(a -> a.name() + ":" + a.dataType()).toList();
    }

    private static boolean isFirst(NamedExpression aggregate) {
        return aggregate instanceof Alias alias && alias.child() instanceof First;
    }

    private static LogicalPlan applyTo(LogicalPlan plan) {
        return applyTo(plan, ALWAYS, TransportVersion.current());
    }

    private static LogicalPlan applyTo(LogicalPlan plan, EsqlFlags flags, TransportVersion minimumVersion) {
        LogicalOptimizerContext context = new LogicalOptimizerContext(
            configuration(Settings.EMPTY),
            FoldContext.small(),
            minimumVersion,
            flags
        );
        return new PlanFetch().apply(plan, context);
    }

    /**
     * The optimized plan of {@code FROM idx | SORT sort | LIMIT 10 | KEEP returned...}, built by hand for fields and
     * relations the analyzer cannot produce in a unit test.
     */
    private static LogicalPlan topNPlan(List<Attribute> returned, Map<String, List<String>> concreteIndices) {
        Attribute sort = field("sort", DataType.LONG);
        List<Attribute> relationOutput = new ArrayList<>(returned);
        relationOutput.add(sort);
        return new Project(Source.EMPTY, topN(relation(relationOutput, concreteIndices), sort), returned);
    }

    private static EsRelation relation(List<Attribute> output, Map<String, List<String>> concreteIndices) {
        return relation("idx", output, concreteIndices);
    }

    private static EsRelation relation(String index, List<Attribute> output, Map<String, List<String>> concreteIndices) {
        Map<String, List<String>> originalIndices = new HashMap<>();
        concreteIndices.keySet().forEach(cluster -> originalIndices.put(cluster, List.of(index)));
        return new EsRelation(
            Source.EMPTY,
            index,
            IndexMode.STANDARD,
            concreteIndices.isEmpty() ? Map.of("", List.of(index)) : originalIndices,
            concreteIndices,
            Map.of(index, new IndexProperties(IndexMode.STANDARD, 0)),
            output
        );
    }

    /**
     * The optimized plan of {@code FORK (SORT sort | LIMIT 10) ... | SORT sort | LIMIT 10 | KEEP returned}, one branch per
     * relation, built by hand for branches the analyzer cannot produce: over other indices or remote clusters.
     */
    private static LogicalPlan forkPlan(Attribute returned, Attribute sort, List<EsRelation> relations) {
        List<LogicalPlan> branches = new ArrayList<>();
        for (EsRelation relation : relations) {
            branches.add(new Project(Source.EMPTY, topN(relation, sort), List.of(returned, sort)));
        }
        Fork fork = new Fork(Source.EMPTY, branches, MergePlan.outputUnion(branches));
        return new Project(Source.EMPTY, topN(fork, sort), List.of(returned));
    }

    /** {@code SORT sort | LIMIT 10}, the cut the data nodes and the coordinator both apply. */
    private static TopN topN(LogicalPlan child, Attribute sort) {
        List<Order> order = List.of(new Order(Source.EMPTY, sort, Order.OrderDirection.ASC, Order.NullsPosition.LAST));
        return new TopN(Source.EMPTY, child, order, EsqlTestUtils.of(10), false);
    }

    /**
     * {@code ENRICH} in the given mode, built by hand because the analyzer rejects a remote {@code ENRICH} after a cut.
     * It adds {@code language_name}, the last column of its output.
     */
    private static Enrich enrich(LogicalPlan child, Enrich.Mode mode, Attribute matchField) {
        return new Enrich(
            Source.EMPTY,
            child,
            mode,
            Literal.keyword(Source.EMPTY, "languages"),
            matchField,
            new EnrichPolicy(EnrichPolicy.MATCH_TYPE, null, List.of("languages_idx"), "first_name", List.of("language_name")),
            Map.of("", "languages_idx"),
            List.of(field("language_name", DataType.KEYWORD))
        );
    }

    private static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }
}
