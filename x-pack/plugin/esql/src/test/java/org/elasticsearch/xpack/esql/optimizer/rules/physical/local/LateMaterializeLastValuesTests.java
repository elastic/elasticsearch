/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Last;
import org.elasticsearch.xpack.esql.expression.function.aggregate.LastDocId;
import org.elasticsearch.xpack.esql.optimizer.AbstractLocalPhysicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalVerifier;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EsSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.EstimatesRowSize;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.planner.AggregateMapper;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/**
 * Checks where {@link LateMaterializeLastValues} reads {@code LAST}'s fields after the data node aggregation, and
 * where it leaves the plan alone. The CSV tests check the results.
 */
public class LateMaterializeLastValuesTests extends AbstractLocalPhysicalPlanOptimizerTests {

    public LateMaterializeLastValuesTests(String name, Configuration config) {
        super(name, config);
    }

    public void testFieldsReadAfterTheAggregation() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | STATS a = LAST(first_name, hire_date), b = LAST(last_name, hire_date), c = COUNT(*) BY languages
            """);

        AggregateExec initial = initialAggregate(plan);
        assertThat("one LAST_DOC_ID serves both LASTs over hire_date", lastDocIds(initial), hasSize(1));
        assertThat(lasts(initial), empty());
        assertThat(extractedBelow(initial), empty());
        assertThat(extractedAbove(plan, initial), contains(List.of("first_name", "last_name")));
    }

    public void testOneDocumentPerSort() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL later = hire_date + 1 day
            | STATS a = LAST(first_name, hire_date), b = LAST(last_name, later) BY languages
            """);

        AggregateExec initial = initialAggregate(plan);
        assertThat(lastDocIds(initial), hasSize(2));
        assertThat(extractedAbove(plan, initial), containsInAnyOrder(List.of("first_name"), List.of("last_name")));
        assertStackedExtractions(plan, initial, 2);
    }

    public void testSameFieldAcrossDifferentSorts() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL later = hire_date + 1 day
            | STATS a = LAST(first_name, hire_date), b = LAST(first_name, later) BY languages
            """);

        AggregateExec initial = initialAggregate(plan);
        assertThat(lastDocIds(initial), hasSize(2));
        assertThat(lasts(initial), empty());
        assertThat(extractedBelow(initial), empty());
        assertThat(extractedAbove(plan, initial), contains(List.of("first_name"), List.of("first_name")));
        assertStackedExtractions(plan, initial, 2);
        List<FieldAttribute> extracted = new ArrayList<>();
        plan.forEachDown(FieldExtractExec.class, extract -> {
            if (extract.anyMatch(node -> node == initial)) {
                extracted.add((FieldAttribute) extract.attributesToExtract().getFirst());
            }
        });
        assertThat(extracted.stream().filter(Attribute::synthetic).toList(), hasSize(1));
        FieldAttribute synthetic = extracted.stream().filter(Attribute::synthetic).findFirst().orElseThrow();
        assertThat(synthetic.name(), not(equalTo("first_name")));
        assertThat(synthetic.fieldName().string(), equalTo("first_name"));
    }

    public void testAggregateOutputShadowingExtractedField() {
        FieldAttribute doc = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "_doc",
            new EsField("_doc", DataType.DOC_DATA_TYPE, Map.of(), false, EsField.TimeSeriesFieldType.UNKNOWN),
            true
        );
        FieldAttribute group = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "first_name",
            new EsField("languages", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.UNKNOWN)
        );
        FieldAttribute sort = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "hire_date",
            new EsField("hire_date", DataType.DATETIME, Map.of(), true, EsField.TimeSeriesFieldType.UNKNOWN)
        );
        FieldAttribute field = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "first_name",
            new EsField("first_name", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.UNKNOWN)
        );
        EsSourceExec source = new EsSourceExec(Source.EMPTY, "test", IndexMode.STANDARD, List.of(doc), null);
        List<NamedExpression> aggs = List.of(group, new Alias(Source.EMPTY, "a", new Last(Source.EMPTY, field, sort)));
        List<Attribute> intermediates = new ArrayList<>();
        intermediates.add(group);
        intermediates.addAll(Expressions.asAttributes(AggregateMapper.mapGrouping(aggs.subList(1, aggs.size()))));
        AggregateExec aggregate = new AggregateExec(
            Source.EMPTY,
            source,
            List.of(group),
            aggs,
            AggregatorMode.INITIAL,
            intermediates,
            null
        );
        LocalPhysicalOptimizerContext ctx = new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            EsqlFlags.DEFAULTS,
            config,
            FoldContext.small(),
            SearchStats.EMPTY
        );

        PhysicalPlan rewritten = new LateMaterializeLastValues().apply(aggregate, ctx);
        AggregateExec initial = initialAggregate(rewritten);
        assertThat(lastDocIds(initial), hasSize(1));
        assertThat(extractedAbove(rewritten, initial), contains(List.of("first_name")));
        List<FieldExtractExec> extracts = new ArrayList<>();
        rewritten.forEachDown(FieldExtractExec.class, extract -> {
            if (extract.anyMatch(node -> node == initial)) {
                extracts.add(extract);
            }
        });
        assertThat(extracts, hasSize(1));
        FieldAttribute extracted = (FieldAttribute) extracts.getFirst().attributesToExtract().getFirst();
        assertTrue("grouping attribute named 'first_name' forces a synthetic attribute", extracted.synthetic());
        assertThat(extracted.name(), not(equalTo("first_name")));
        assertThat(extracted.fieldName().string(), equalTo("first_name"));
    }

    public void testRowSizeEstimateAccountsForStackedSorts() {
        PhysicalPlan oneSort = EstimatesRowSize.estimateRowSize(0, plannerOptimizer.plan("""
            FROM test
            | STATS a = LAST(first_name, hire_date), b = LAST(last_name, hire_date) BY languages
            """));
        PhysicalPlan twoSorts = EstimatesRowSize.estimateRowSize(0, plannerOptimizer.plan("""
            FROM test
            | EVAL later = hire_date + 1 day
            | STATS a = LAST(first_name, hire_date), b = LAST(last_name, later) BY languages
            """));

        int oneSortSize = initialAggregate(oneSort).estimatedRowSize();
        int twoSortsSize = initialAggregate(twoSorts).estimatedRowSize();
        assertThat(
            twoSortsSize - oneSortSize,
            equalTo(DataType.DOC_DATA_TYPE.estimatedSize() + DocVector.SHARD_SEGMENT_DOC_MAP_PER_ROW_OVERHEAD)
        );
    }

    public void testLegacyDottedUnmappedKeywordFieldAcrossSorts() {
        FieldAttribute doc = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "_doc",
            new EsField("_doc", DataType.DOC_DATA_TYPE, Map.of(), false, EsField.TimeSeriesFieldType.UNKNOWN),
            true
        );
        FieldAttribute group = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "g",
            new EsField("g", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.UNKNOWN)
        );
        FieldAttribute sort1 = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "s1",
            new EsField("s1", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.UNKNOWN)
        );
        FieldAttribute sort2 = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "s2",
            new EsField("s2", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.UNKNOWN)
        );
        // Simulates a pre-esql_unmapped_keyword_leaf_name coordinator: parentName is "obj" and EsField name is full "obj.value".
        FieldAttribute legacyDotted = new FieldAttribute(
            Source.EMPTY,
            "obj",
            null,
            "obj.value",
            new PotentiallyUnmappedKeywordEsField("obj.value"),
            false
        );
        EsSourceExec source = new EsSourceExec(Source.EMPTY, "test", IndexMode.STANDARD, List.of(doc), null);
        List<NamedExpression> aggs = List.of(
            group,
            new Alias(Source.EMPTY, "a", new Last(Source.EMPTY, legacyDotted, sort1)),
            new Alias(Source.EMPTY, "b", new Last(Source.EMPTY, legacyDotted, sort2))
        );
        List<Attribute> intermediates = new ArrayList<>();
        intermediates.add(group);
        intermediates.addAll(Expressions.asAttributes(AggregateMapper.mapGrouping(aggs.subList(1, aggs.size()))));
        AggregateExec aggregate = new AggregateExec(
            Source.EMPTY,
            source,
            List.of(group),
            aggs,
            AggregatorMode.INITIAL,
            intermediates,
            null
        );
        LocalPhysicalOptimizerContext ctx = new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            EsqlFlags.DEFAULTS,
            config,
            FoldContext.small(),
            SearchStats.EMPTY
        );
        PhysicalPlan rewritten = new LateMaterializeLastValues().apply(aggregate, ctx);
        AggregateExec rewrittenAgg = initialAggregate(rewritten);
        assertThat(extractedAbove(rewritten, rewrittenAgg), contains(List.of("obj.value"), List.of("obj.value")));
        assertStackedExtractions(rewritten, rewrittenAgg, 2);
    }

    public void testFieldExtractExecRequiresDocSourceAttribute() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | STATS a = LAST(first_name, hire_date) BY languages
            """);
        AggregateExec initial = initialAggregate(plan);
        Attribute nonDoc = initial.output().stream().filter(a -> EsQueryExec.isDocAttribute(a) == false).findFirst().orElseThrow();
        FieldExtractExec invalid = new FieldExtractExec(
            Source.EMPTY,
            initial,
            List.of(),
            nonDoc,
            MappedFieldType.FieldExtractPreference.NONE
        );
        Failures failures = PhysicalVerifier.LOCAL_INSTANCE.verify(invalid, invalid.output());
        assertThat(failures.toString(), containsString("must read a [_doc] attribute"));
    }

    public void testIsNotNullChecksDoNotCountAsReads() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL seen = CASE(first_name IS NOT NULL, hire_date, null)
            | STATS a = LAST(first_name, seen) BY languages
            """);

        assertThat(lastDocIds(initialAggregate(plan)), hasSize(1));
    }

    /** A field read per row anyway gains nothing from being read again for the winners. */
    public void testNotAppliedWhenFieldIsReadPerRow() {
        for (String query : List.of("""
            FROM test
            | STATS a = LAST(first_name, hire_date), v = VALUES(first_name) BY languages
            """, """
            FROM test
            | EVAL l = LENGTH(first_name)
            | STATS a = LAST(first_name, hire_date), m = MAX(l) BY languages
            """)) {
            AggregateExec initial = initialAggregate(plannerOptimizer.plan(query));
            assertThat(query, lastDocIds(initial), empty());
            assertThat(query, lasts(initial), hasSize(1));
        }
    }

    public void testNotAppliedOutsideItsShape() {
        for (String query : List.of("""
            FROM test
            | STATS a = LAST(first_name, hire_date)
            """, """
            FROM test
            | STATS a = LAST(salary, hire_date) BY languages
            """, """
            FROM test
            | STATS a = LAST(first_name, hire_date) WHERE emp_no > 10 BY languages
            """)) {
            AggregateExec initial = initialAggregate(plannerOptimizer.plan(query));
            assertThat(query, lastDocIds(initial), empty());
        }
    }

    /**
     * The fields are read from the documents of the index the aggregation reads. A field a {@code LOOKUP JOIN} adds comes
     * from another index, even under the name of a field of the main index, so it can't be read from those documents.
     */
    public void testNotAppliedToFieldsFromALookupJoin() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | STATS a = LAST(first_name, hire_date), b = LAST(language_name, hire_date) BY languages
            """);
        AggregateExec initial = initialAggregate(plan);
        assertThat(lastDocIds(initial), hasSize(1));
        assertThat(lasts(initial).stream().map(last -> ((Attribute) last.field()).name()).toList(), contains("language_name"));
        assertThat(extractedAbove(plan, initial), contains(List.of("first_name")));

        String shadowed = """
            FROM test
            | LOOKUP JOIN test_lookup ON emp_no
            | STATS a = LAST(last_name, hire_date) BY languages
            """;
        initial = initialAggregate(plannerOptimizer.plan(shadowed));
        assertThat(shadowed, lastDocIds(initial), empty());
        assertThat(shadowed, lasts(initial), hasSize(1));
    }

    /**
     * When two distinct {@code LAST} aggregations collapse to equal functions on a data node because both fields
     * are missing there, the local plan must still output every intermediate attribute the coordinator's exchange
     * expects, while computing the duplicate aggregate only once.
     */
    public void testDuplicateNonLateAggregatesFromLocallyMissingFields() {
        SearchStats missingTwoFields = new EsqlTestUtils.TestConfigurableSearchStats().exclude(
            EsqlTestUtils.TestConfigurableSearchStats.Config.EXISTS,
            "last_name",
            "job.raw"
        );
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL s = CASE(first_name IS NOT NULL OR last_name IS NOT NULL OR job.raw IS NOT NULL, hire_date, null)
            | STATS f0 = LAST(first_name, s), f1 = LAST(last_name, s), f2 = LAST(job.raw, s) BY languages
            """, missingTwoFields);

        AggregateExec initial = initialAggregate(plan);
        assertThat("one LAST_DOC_ID serves the mapped LAST", lastDocIds(initial), hasSize(1));
        assertThat("duplicate missing-field LASTs are computed once", lasts(initial), hasSize(1));
        int lastStateWidth = AggregateMapper.intermediateStateDesc(lasts(initial).getFirst(), true).size();
        int lastDocIdStateWidth = AggregateMapper.intermediateStateDesc(lastDocIds(initial).getFirst(), true).size();
        assertThat(
            "initial intermediate layout matches 1 group + 1 kept LAST + 1 LAST_DOC_ID",
            initial.output(),
            hasSize(1 + lastStateWidth + lastDocIdStateWidth)
        );
        assertThat(extractedAbove(plan, initial), contains(List.of("first_name")));

        List<ExchangeExec> exchanges = new ArrayList<>();
        plan.forEachDown(ExchangeExec.class, exchanges::add);
        assertThat(exchanges, hasSize(1));
        ExchangeExec exchange = exchanges.getFirst();
        assertThat("coordinator exchange expects 1 group + 3 LAST states", exchange.output(), hasSize(1 + 3 * lastStateWidth));
        assertThat("local plan output matches coordinator exchange", exchange.child().output(), hasSize(exchange.output().size()));
    }

    public void testDuplicateLateAggregates() {
        FieldAttribute doc = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "_doc",
            new EsField("_doc", DataType.DOC_DATA_TYPE, Map.of(), false, EsField.TimeSeriesFieldType.UNKNOWN),
            true
        );
        FieldAttribute group = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "g",
            new EsField("g", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.UNKNOWN)
        );
        FieldAttribute sort = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "s",
            new EsField("s", DataType.DATETIME, Map.of(), true, EsField.TimeSeriesFieldType.UNKNOWN)
        );
        FieldAttribute field = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "first_name",
            new EsField("first_name", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.UNKNOWN)
        );
        EsSourceExec source = new EsSourceExec(Source.EMPTY, "test", IndexMode.STANDARD, List.of(doc, group, sort), null);
        Last last = new Last(Source.EMPTY, field, sort);
        int lastStateWidth = AggregateMapper.intermediateStateDesc(last, true).size();
        List<NamedExpression> aggs = List.of(group, new Alias(Source.EMPTY, "a", last), new Alias(Source.EMPTY, "b", last));
        List<Attribute> intermediates = new ArrayList<>();
        intermediates.add(group);
        intermediates.addAll(Expressions.asAttributes(AggregateMapper.mapGrouping(aggs.subList(1, aggs.size()))));
        assertThat(intermediates, hasSize(1 + 2 * lastStateWidth));
        AggregateExec aggregate = new AggregateExec(
            Source.EMPTY,
            source,
            List.of(group),
            aggs,
            AggregatorMode.INITIAL,
            intermediates,
            null
        );
        LocalPhysicalOptimizerContext ctx = new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            EsqlFlags.DEFAULTS,
            config,
            FoldContext.small(),
            SearchStats.EMPTY
        );

        PhysicalPlan rewritten = new LateMaterializeLastValues().apply(aggregate, ctx);
        Failures failures = PhysicalVerifier.LOCAL_INSTANCE.verify(rewritten, intermediates);
        assertThat(failures.toString(), failures.hasFailures(), equalTo(false));
        AggregateExec initial = initialAggregate(rewritten);
        assertThat(lastDocIds(initial), hasSize(1));
        assertThat(lasts(initial), empty());
        assertThat(extractedAbove(rewritten, initial), contains(List.of("first_name")));
        assertThat(rewritten.output(), equalTo(intermediates));
    }

    private static AggregateExec initialAggregate(PhysicalPlan plan) {
        List<AggregateExec> initial = new ArrayList<>();
        plan.forEachDown(AggregateExec.class, agg -> {
            if (agg.getMode() == AggregatorMode.INITIAL) {
                initial.add(agg);
            }
        });
        assertThat(initial, hasSize(1));
        return initial.getFirst();
    }

    private static List<LastDocId> lastDocIds(AggregateExec aggregate) {
        return aggregate.aggregates().stream().map(Alias::unwrap).filter(LastDocId.class::isInstance).map(LastDocId.class::cast).toList();
    }

    private static List<Last> lasts(AggregateExec aggregate) {
        return aggregate.aggregates().stream().map(Alias::unwrap).filter(Last.class::isInstance).map(Last.class::cast).toList();
    }

    private static List<String> extractedBelow(AggregateExec aggregate) {
        List<String> names = new ArrayList<>();
        aggregate.child().forEachDown(FieldExtractExec.class, extract -> {
            for (Attribute attr : extract.attributesToExtract()) {
                if (attr.name().equals("first_name") || attr.name().equals("last_name")) {
                    names.add(attr.name());
                }
            }
        });
        return names;
    }

    /** The fields each extraction above {@code aggregate} reads, one list per extraction. */
    private static List<List<String>> extractedAbove(PhysicalPlan plan, AggregateExec aggregate) {
        List<List<String>> extracted = new ArrayList<>();
        plan.forEachDown(FieldExtractExec.class, extract -> {
            if (extract.anyMatch(node -> node == aggregate)) {
                extracted.add(
                    extract.attributesToExtract()
                        .stream()
                        .map(attr -> attr instanceof FieldAttribute fa ? fa.fieldName().string() : attr.name())
                        .toList()
                );
            }
        });
        return extracted;
    }

    /**
     * Checks that multi-sort extractions stack directly above {@code aggregate}, each targeting its own
     * {@code _doc} output without intermediate per-sort {@link EvalExec} or {@link ProjectExec} hops.
     */
    private static void assertStackedExtractions(PhysicalPlan plan, AggregateExec aggregate, int expectedSorts) {
        Set<Attribute> docOutputs = aggregate.output().stream().filter(EsQueryExec::isDocAttribute).collect(Collectors.toSet());
        assertThat(docOutputs, hasSize(expectedSorts));

        List<FieldExtractExec> extracts = new ArrayList<>();
        List<EvalExec> evals = new ArrayList<>();
        List<ProjectExec> projects = new ArrayList<>();
        plan.forEachDown(node -> {
            if (node == aggregate || node.anyMatch(n -> n == aggregate) == false) {
                return;
            }
            if (node instanceof FieldExtractExec extract) {
                extracts.add(extract);
            } else if (node instanceof EvalExec eval) {
                evals.add(eval);
            } else if (node instanceof ProjectExec project) {
                projects.add(project);
            }
        });
        assertThat(extracts, hasSize(expectedSorts));
        Set<Attribute> sources = extracts.stream().map(FieldExtractExec::sourceAttribute).collect(Collectors.toSet());
        assertThat(sources, hasSize(expectedSorts));
        assertThat(sources, containsInAnyOrder(docOutputs.toArray(Attribute[]::new)));
        assertThat("one EvalExec renames all sorts together", evals, hasSize(1));
        assertThat("no per-sort drop ProjectExec between extractions", projects, hasSize(1));
    }
}
