/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.FunctionEsField;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchPhrase;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDenseVector;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.SpatialDocValuesFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FieldExtract;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Length;
import org.elasticsearch.xpack.esql.expression.function.vector.DotProduct;
import org.elasticsearch.xpack.esql.expression.function.vector.Knn;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.optimizer.AbstractLocalPhysicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.TestPlannerOptimizer;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.CompoundOutputEvalExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.IpLocationExec;
import org.elasticsearch.xpack.esql.plan.physical.LookupJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.MergeExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.RegexExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.stats.SearchStats;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.elasticsearch.test.TransportVersionUtils.randomVersionSupporting;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.logicalOptimizerContext;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.nestedAnalyzer;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.startsWith;

/**
 * Note: this test does not verify the entire plan, it only looks for the specific changes this rule is meant to apply.
 * For full plan verification, see the golden tests in {@link PushExpressionToFieldLoadGoldenTests}
 */
public class PushExpressionsToFieldLoadTests extends AbstractLocalPhysicalPlanOptimizerTests {
    private TestPlannerOptimizer allTypesPlannerOptimizer;
    private TestPlannerOptimizer tsPlannerOptimizer;
    private TestPlannerOptimizer flattenedPlannerOptimizer;

    public PushExpressionsToFieldLoadTests(String name, Configuration config) {
        super(name, config);
    }

    @Before
    public void initPushTests() {
        Analyzer allTypesAnalyzer = EsqlTestUtils.analyzer()
            .configuration(config)
            .addIndex("test_all", "mapping-all-types.json")
            .buildAnalyzer();
        allTypesPlannerOptimizer = new TestPlannerOptimizer(config, allTypesAnalyzer);

        Analyzer flattenedAnalyzer = EsqlTestUtils.analyzer()
            .configuration(config)
            .addIndex("test", "mapping-flattened_keyed.json")
            .buildAnalyzer();
        flattenedPlannerOptimizer = new TestPlannerOptimizer(config, flattenedAnalyzer);

        Analyzer tsAnalyzer = EsqlTestUtils.analyzer()
            .configuration(config)
            .addIndex("k8s", "k8s-mappings.json", IndexMode.TIME_SERIES)
            .addIndex("k8s-downsampled", "k8s-downsampled-mappings.json", IndexMode.TIME_SERIES)
            .buildAnalyzer();
        tsPlannerOptimizer = new TestPlannerOptimizer(
            config,
            tsAnalyzer,
            new LogicalPlanOptimizer(logicalOptimizerContext(config, FoldContext.small(), TransportVersion.current()))
        );
    }

    // ---- LENGTH push tests ----

    public void testLengthInEval() {
        // The SORT ensures the EVAL is below the exchange boundary (inside the
        // data-node fragment) so the local physical optimizer can push it.
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL l = LENGTH(last_name)
            | SORT emp_no
            | LIMIT 10
            | KEEP l
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "last_name", BlockLoaderFunctionConfig.Function.LENGTH);
        assertThat(pushed, hasSize(1));
    }

    public void testLengthInWhere() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | WHERE LENGTH(last_name) > 1
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "last_name", BlockLoaderFunctionConfig.Function.LENGTH);
        assertThat(pushed, hasSize(1));

        FilterExec filterExec = findFirst(plan, FilterExec.class);
        assertNotNull("Should find FilterExec", filterExec);
        GreaterThan gt = as(filterExec.condition(), GreaterThan.class);
        assertLengthPushdown(gt.left(), "last_name");
    }

    public void testLengthInStats() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | STATS l = SUM(LENGTH(last_name))
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "last_name", BlockLoaderFunctionConfig.Function.LENGTH);
        assertThat(pushed, hasSize(1));

        EvalExec evalExec = findFirst(plan, EvalExec.class, e -> e.fields().stream().anyMatch(f -> {
            if (f.child() instanceof FieldAttribute fa) {
                return fa.field() instanceof FunctionEsField fef
                    && fef.functionConfig().function() == BlockLoaderFunctionConfig.Function.LENGTH;
            }
            return false;
        }));
        assertNotNull("Should find EvalExec with LENGTH pushdown", evalExec);
    }

    public void testLengthInEvalAfterManyRenames() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL l1 = last_name
            | EVAL l2 = l1
            | EVAL l3 = l2
            | EVAL l = LENGTH(l3)
            | SORT emp_no
            | LIMIT 10
            | KEEP l
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "last_name", BlockLoaderFunctionConfig.Function.LENGTH);
        assertThat(pushed, hasSize(1));
    }

    public void testLengthInWhereAndEval() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | WHERE LENGTH(last_name) > 1
            | EVAL l = LENGTH(last_name)
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "last_name", BlockLoaderFunctionConfig.Function.LENGTH);
        assertThat("Duplicate LENGTH(last_name) should be deduplicated to one pushed field", pushed, hasSize(1));
    }

    public void testLengthPushdownZoo() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL a1 = LENGTH(last_name), a2 = LENGTH(last_name), a3 = LENGTH(last_name),
                   a4 = abs(LENGTH(last_name)) + a1 + LENGTH(first_name) * 3
            | WHERE a1 > 1 and LENGTH(last_name) > 1
            | STATS l = SUM(LENGTH(last_name)) + AVG(a3) + SUM(LENGTH(first_name))
            """);

        List<FieldAttribute> lastNamePushed = findPushedFields(plan, "last_name", BlockLoaderFunctionConfig.Function.LENGTH);
        List<FieldAttribute> firstNamePushed = findPushedFields(plan, "first_name", BlockLoaderFunctionConfig.Function.LENGTH);

        assertThat("All LENGTH(last_name) should share one pushed field", lastNamePushed, hasSize(1));
        assertThat("LENGTH(first_name) should have its own pushed field", firstNamePushed, hasSize(1));
    }

    public void testLengthInStatsTwice() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | STATS l = SUM(LENGTH(last_name)) + AVG(LENGTH(last_name))
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "last_name", BlockLoaderFunctionConfig.Function.LENGTH);
        assertThat("Duplicate LENGTH(last_name) should share one pushed field", pushed, hasSize(1));
    }

    public void testLengthTwoFields() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | STATS last_name = SUM(LENGTH(last_name)), first_name = SUM(LENGTH(first_name))
            """);

        List<FieldAttribute> lastNamePushed = findPushedFields(plan, "last_name", BlockLoaderFunctionConfig.Function.LENGTH);
        List<FieldAttribute> firstNamePushed = findPushedFields(plan, "first_name", BlockLoaderFunctionConfig.Function.LENGTH);

        assertThat(lastNamePushed, hasSize(1));
        assertThat(firstNamePushed, hasSize(1));
    }

    // ---- IS NOT NULL push tests ----

    public void testIsNotNullInEval() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL has = last_name IS NOT NULL
            | SORT emp_no
            | LIMIT 10
            | KEEP has
            """);

        assertThat(findPushedFields(plan, "last_name", BlockLoaderFunctionConfig.Function.IS_NOT_NULL), hasSize(1));
        assertThat("only presence is loaded", findExtracted(plan, "last_name"), empty());
    }

    /**
     * The shape that motivates the push: a timestamp kept only for rows where any of several fields has a value, with the
     * fields never read otherwise.
     */
    public void testIsNotNullInCaseFeedingStats() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL seen = CASE(first_name IS NOT NULL OR last_name IS NOT NULL, emp_no, null)
            | STATS m = MAX(seen) BY languages
            """);

        assertThat(findPushedFields(plan, "first_name", BlockLoaderFunctionConfig.Function.IS_NOT_NULL), hasSize(1));
        assertThat(findPushedFields(plan, "last_name", BlockLoaderFunctionConfig.Function.IS_NOT_NULL), hasSize(1));
        assertThat(findExtracted(plan, "first_name"), empty());
        assertThat(findExtracted(plan, "last_name"), empty());
    }

    /**
     * Not pushed where presence is not enough or buys nothing: a field read for its values anyway, a filter, which Lucene
     * answers, or a field that is not a keyword.
     */
    public void testIsNotNullNotPushed() {
        for (String query : List.of("""
            FROM test
            | EVAL has = last_name IS NOT NULL, l = last_name
            | SORT emp_no
            | LIMIT 10
            | KEEP has, l
            """, """
            FROM test
            | EVAL seen = CASE(last_name IS NOT NULL, emp_no, null)
            | STATS m = MAX(seen), v = VALUES(last_name) BY languages
            """, """
            FROM test
            | WHERE last_name IS NOT NULL
            | KEEP emp_no
            """)) {
            PhysicalPlan plan = plannerOptimizer.plan(query);
            assertThat(query, findPushedFields(plan, "last_name", BlockLoaderFunctionConfig.Function.IS_NOT_NULL), empty());
        }
    }

    /**
     * A field read after an aggregation is read once per group, so it does not stop {@code IS NOT NULL} below the
     * aggregation from loading presence only. The same read below the aggregation does.
     */
    public void testReadsAboveAnAggregationAreNotPerRow() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | STATS c = COUNT(*) BY languages
            """);
        AggregateExec aggregate = findFirst(plan, AggregateExec.class, a -> a.getMode() == AggregatorMode.INITIAL);
        FieldAttribute field = EsqlTestUtils.getFieldAttribute("last_name", DataType.KEYWORD);
        MappedFieldType.FieldExtractPreference preference = MappedFieldType.FieldExtractPreference.NONE;

        PhysicalPlan above = new FieldExtractExec(Source.EMPTY, aggregate, List.of(field), preference);
        assertThat(PushExpressionsToFieldLoad.fieldsReadPerRow(above).contains(field.id()), is(false));

        PhysicalPlan below = aggregate.replaceChild(new FieldExtractExec(Source.EMPTY, aggregate.child(), List.of(field), preference));
        assertThat(PushExpressionsToFieldLoad.fieldsReadPerRow(below).contains(field.id()), is(true));
    }

    // ---- ROUND_TO push tests ----

    public void testRoundToInEval() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL r = ROUND_TO(hire_date, "2023-01-01"::datetime, "2023-06-01"::datetime, "2024-01-01"::datetime)
            | SORT emp_no
            | LIMIT 10
            | KEEP r
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "hire_date", BlockLoaderFunctionConfig.Function.ROUND_TO);
        assertThat(pushed, hasSize(1));
    }

    /**
     * The block loader rounds every value of a multivalued document, but {@code ROUND_TO} evaluates to {@code null} (and warns)
     * for multivalued input. Pushing it down without proof that the field is single-valued would therefore change results, e.g.
     * a {@code STATS ... BY BUCKET(mv_date, ...)} would put a single document into several buckets.
     */
    public void testRoundToNotPushedWhenFieldMayBeMultiValued() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL r = ROUND_TO(hire_date, "2023-01-01"::datetime, "2023-06-01"::datetime, "2024-01-01"::datetime)
            | SORT emp_no
            | LIMIT 10
            | KEEP r
            """, new EsqlTestUtils.TestSearchStats(true, true));

        assertThat(findPushedFields(plan, "hire_date", BlockLoaderFunctionConfig.Function.ROUND_TO), hasSize(0));
    }

    public void testRoundToInWhere() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | WHERE ROUND_TO(hire_date, "2023-01-01"::datetime, "2023-06-01"::datetime, "2024-01-01"::datetime) > "2023-01-01"::datetime
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "hire_date", BlockLoaderFunctionConfig.Function.ROUND_TO);
        assertThat(pushed, hasSize(1));

        FilterExec filterExec = findFirst(plan, FilterExec.class);
        assertNotNull("Should find FilterExec", filterExec);
        GreaterThan gt = as(filterExec.condition(), GreaterThan.class);
        assertRoundToPushdown(gt.left(), "hire_date");
    }

    public void testRoundToInEvalWithLongField() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = allTypesPlannerOptimizer.plan("""
            FROM test_all
            | EVAL r = ROUND_TO(long, 100, 200, 300)
            | SORT integer
            | LIMIT 10
            | KEEP r
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "long", BlockLoaderFunctionConfig.Function.ROUND_TO);
        assertThat(pushed, hasSize(1));
    }

    public void testRoundToInEvalAfterManyRenames() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL h1 = hire_date
            | EVAL h2 = h1
            | EVAL h3 = h2
            | EVAL r = ROUND_TO(h3, "2023-01-01"::datetime, "2023-06-01"::datetime, "2024-01-01"::datetime)
            | SORT emp_no
            | LIMIT 10
            | KEEP r
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "hire_date", BlockLoaderFunctionConfig.Function.ROUND_TO);
        assertThat(pushed, hasSize(1));
    }

    public void testRoundToInWhereAndEval() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | WHERE ROUND_TO(hire_date, "2023-01-01"::datetime, "2023-06-01"::datetime, "2024-01-01"::datetime) > "2023-01-01"::datetime
            | EVAL r = ROUND_TO(hire_date, "2023-01-01"::datetime, "2023-06-01"::datetime, "2024-01-01"::datetime)
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "hire_date", BlockLoaderFunctionConfig.Function.ROUND_TO);
        assertThat("Duplicate ROUND_TO(hire_date, ...) should be deduplicated to one pushed field", pushed, hasSize(1));
    }

    public void testRoundToPushdownZoo() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = allTypesPlannerOptimizer.plan("""
            FROM test_all
            | EVAL a1 = ROUND_TO(long, 100, 200, 300), a2 = ROUND_TO(long, 100, 200, 300), a3 = ROUND_TO(long, 100, 200, 300),
                   a4 = abs(ROUND_TO(long, 100, 200, 300)) + a1,
                   b1 = ROUND_TO(date, "2023-01-01"::date, "2024-01-01"::date)
            | WHERE a1 > 1 AND ROUND_TO(long, 100, 200, 300) > 1
            | SORT integer
            | LIMIT 10
            | KEEP a1, a2, a3, a4, b1
            """);

        List<FieldAttribute> longPushed = findPushedFields(plan, "long", BlockLoaderFunctionConfig.Function.ROUND_TO);
        List<FieldAttribute> datePushed = findPushedFields(plan, "date", BlockLoaderFunctionConfig.Function.ROUND_TO);

        assertThat("All ROUND_TO(long, ...) should share one pushed field", longPushed, hasSize(1));
        assertThat("ROUND_TO(date, ...) should have its own pushed field", datePushed, hasSize(1));
    }

    public void testRoundToInEvalTwice() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = allTypesPlannerOptimizer.plan("""
            FROM test_all
            | EVAL l1 = ROUND_TO(long, 100, 200, 300), l2 = ROUND_TO(long, 100, 200, 300) + 1
            | SORT integer
            | LIMIT 10
            | KEEP l1, l2
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "long", BlockLoaderFunctionConfig.Function.ROUND_TO);
        assertThat("Duplicate ROUND_TO(long, ...) should share one pushed field", pushed, hasSize(1));
    }

    public void testRoundToTwoFields() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = allTypesPlannerOptimizer.plan("""
            FROM test_all
            | EVAL d = ROUND_TO(date, "2023-01-01"::date, "2024-01-01"::date),
                  l = ROUND_TO(long, 100, 200, 300)
            | SORT integer
            | LIMIT 10
            | KEEP d, l
            """);

        List<FieldAttribute> datePushed = findPushedFields(plan, "date", BlockLoaderFunctionConfig.Function.ROUND_TO);
        List<FieldAttribute> longPushed = findPushedFields(plan, "long", BlockLoaderFunctionConfig.Function.ROUND_TO);

        assertThat(datePushed, hasSize(1));
        assertThat(longPushed, hasSize(1));
    }

    // ---- ROUND_TO push tests (TS mode) ----
    //
    // These tests verify that ROUND_TO is NOT pushed to the block loader in TS
    // mode. The TS command uses a different execution strategy for ROUND_TO
    // (query-and-tags rewrite via {@link ReplaceRoundToWithQueryAndTags}), so the
    // block loader push must be skipped.

    /**
     * Verifies ROUND_TO on a long field is NOT pushed to the block loader in TS mode.
     */
    public void testRoundToInTsEval() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = tsPlannerOptimizer.plan("""
            TS k8s
            | EVAL r = ROUND_TO(events_received, 100, 200, 300)
            | SORT @timestamp
            | LIMIT 10
            | KEEP r
            """, tsSearchStats());

        List<FieldAttribute> pushed = findPushedFields(plan, "events_received", BlockLoaderFunctionConfig.Function.ROUND_TO);
        assertThat(pushed, hasSize(0));
    }

    /**
     * Verifies ROUND_TO on a datetime field ({@code @timestamp}) is NOT pushed
     * to the block loader in TS mode.
     */
    public void testRoundToTimestampInTsEval() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = tsPlannerOptimizer.plan("""
            TS k8s
            | EVAL r = ROUND_TO(@timestamp, "2023-01-01"::datetime, "2023-06-01"::datetime, "2024-01-01"::datetime)
            | SORT @timestamp
            | LIMIT 10
            | KEEP r
            """, tsSearchStats());

        List<FieldAttribute> pushed = findPushedFields(plan, "@timestamp", BlockLoaderFunctionConfig.Function.ROUND_TO);
        assertThat(pushed, hasSize(0));
    }

    /**
     * Verifies ROUND_TO in a WHERE filter is NOT pushed to the block loader in TS mode.
     */
    public void testRoundToInTsWhere() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = tsPlannerOptimizer.plan("""
            TS k8s
            | WHERE ROUND_TO(events_received, 100, 200, 300) > 100
            """, tsSearchStats());

        List<FieldAttribute> pushed = findPushedFields(plan, "events_received", BlockLoaderFunctionConfig.Function.ROUND_TO);
        assertThat(pushed, hasSize(0));
    }

    /**
     * Verifies that ROUND_TO in both WHERE and EVAL is NOT pushed in TS mode.
     */
    public void testRoundToInTsWhereAndEval() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = tsPlannerOptimizer.plan("""
            TS k8s
            | WHERE ROUND_TO(events_received, 100, 200, 300) > 100
            | EVAL r = ROUND_TO(events_received, 100, 200, 300)
            """, tsSearchStats());

        List<FieldAttribute> pushed = findPushedFields(plan, "events_received", BlockLoaderFunctionConfig.Function.ROUND_TO);
        assertThat(pushed, hasSize(0));
    }

    /**
     * Verifies that ROUND_TO on two different fields is NOT pushed in TS mode.
     */
    public void testRoundToTwoFieldsInTs() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = tsPlannerOptimizer.plan("""
            TS k8s
            | EVAL t = ROUND_TO(@timestamp, "2023-01-01"::datetime, "2024-01-01"::datetime),
                  e = ROUND_TO(events_received, 100, 200, 300)
            | SORT @timestamp
            | LIMIT 10
            | KEEP t, e
            """, tsSearchStats());

        List<FieldAttribute> timestampPushed = findPushedFields(plan, "@timestamp", BlockLoaderFunctionConfig.Function.ROUND_TO);
        List<FieldAttribute> eventsPushed = findPushedFields(plan, "events_received", BlockLoaderFunctionConfig.Function.ROUND_TO);

        assertThat(timestampPushed, hasSize(0));
        assertThat(eventsPushed, hasSize(0));
    }

    /**
     * Verifies ROUND_TO is NOT pushed when using FROM against a time-series index.
     * The check is based on index metadata, not the source command, so FROM queries
     * targeting time-series indices are also skipped.
     */
    public void testRoundToInFromAgainstTimeSeriesIndex() {
        assumeTrue("ROUND_TO block loader must be enabled", EsqlCapabilities.Cap.ROUND_TO_BLOCK_LOADER.isEnabled());
        PhysicalPlan plan = tsPlannerOptimizer.plan("""
            FROM k8s
            | EVAL r = ROUND_TO(events_received, 100, 200, 300)
            | SORT @timestamp
            | LIMIT 10
            | KEEP r
            """, tsSearchStats());

        List<FieldAttribute> pushed = findPushedFields(plan, "events_received", BlockLoaderFunctionConfig.Function.ROUND_TO);
        assertThat(pushed, hasSize(0));
    }

    // ---- Vector function push tests ----

    public void testVectorFunctionsReplaced() {
        SimilarityFunctionTestCase testCase = SimilarityFunctionTestCase.random("dense_vector");
        PhysicalPlan plan = allTypesPlannerOptimizer.plan(String.format(Locale.ROOT, """
            from test_all
            | eval s = %s
            | sort s desc
            | limit 1
            """, testCase.toQuery()));

        EvalExec evalExec = findFirst(plan, EvalExec.class, e -> e.fields().stream().anyMatch(f -> f.name().equals("s")));
        assertNotNull("Should find EvalExec with field 's'", evalExec);
        Alias sAlias = evalExec.fields().stream().filter(f -> f.name().equals("s")).findFirst().orElseThrow();
        FieldAttribute fieldAttr = as(sAlias.child(), FieldAttribute.class);
        assertThat(fieldAttr.fieldName().string(), equalTo("dense_vector"));
        assertThat(fieldAttr.name(), startsWith(testCase.toFieldAttrName()));
        FunctionEsField field = as(fieldAttr.field(), FunctionEsField.class);
        as(field.functionConfig(), DenseVectorFieldMapper.VectorSimilarityFunctionConfig.class);
    }

    /**
     * A one-element query vector reaches the pushdown as a single number rather than a list. Running it through the planner checks
     * that the query still gets pushed down to field loading instead of failing with a {@link ClassCastException}.
     */
    public void testVectorFunctionWithSingleElementVectorReplaced() {
        float value = randomIntBetween(-100, 100);
        PhysicalPlan plan = allTypesPlannerOptimizer.plan(String.format(Locale.ROOT, """
            from test_all
            | eval s = v_cosine(dense_vector, [%s])
            | sort s desc
            | limit 1
            """, value));

        EvalExec evalExec = findFirst(plan, EvalExec.class, e -> e.fields().stream().anyMatch(f -> f.name().equals("s")));
        assertNotNull("Should find EvalExec with field 's'", evalExec);
        Alias sAlias = evalExec.fields().stream().filter(f -> f.name().equals("s")).findFirst().orElseThrow();
        FieldAttribute fieldAttr = as(sAlias.child(), FieldAttribute.class);
        assertThat(fieldAttr.fieldName().string(), equalTo("dense_vector"));
        FunctionEsField field = as(fieldAttr.field(), FunctionEsField.class);
        var config = as(field.functionConfig(), DenseVectorFieldMapper.VectorSimilarityFunctionConfig.class);
        assertArrayEquals(new float[] { value }, config.vector(), 0.0f);
    }

    public void testVectorFunctionsReplacedWithTopN() {
        SimilarityFunctionTestCase testCase = SimilarityFunctionTestCase.random("dense_vector");
        PhysicalPlan plan = allTypesPlannerOptimizer.plan(String.format(Locale.ROOT, """
            from test_all
            | eval s = %s
            | sort s desc
            | limit 1
            | keep s
            """, testCase.toQuery()));

        EvalExec evalExec = findFirst(plan, EvalExec.class, e -> e.fields().stream().anyMatch(f -> {
            if (f.name().equals("s") && f.child() instanceof FieldAttribute fa) {
                return fa.name().startsWith(testCase.toFieldAttrName());
            }
            return false;
        }));
        assertNotNull("Should find EvalExec with pushed vector function for 's'", evalExec);
    }

    public void testVectorFunctionsInWhere() {
        SimilarityFunctionTestCase testCase = SimilarityFunctionTestCase.random("dense_vector");
        PhysicalPlan plan = allTypesPlannerOptimizer.plan(String.format(Locale.ROOT, """
            from test_all
            | where %s > 0.5
            | keep dense_vector
            """, testCase.toQuery()));

        FilterExec filterExec = findFirst(plan, FilterExec.class);
        assertNotNull("Should find FilterExec", filterExec);
        GreaterThan gt = as(filterExec.condition(), GreaterThan.class);
        FieldAttribute fieldAttr = as(gt.left(), FieldAttribute.class);
        assertThat(fieldAttr.fieldName().string(), equalTo("dense_vector"));
        assertThat(fieldAttr.name(), startsWith(testCase.toFieldAttrName()));
        as(fieldAttr.field(), FunctionEsField.class);
    }

    public void testVectorFunctionsInStats() {
        SimilarityFunctionTestCase testCase = SimilarityFunctionTestCase.random("dense_vector");
        PhysicalPlan plan = allTypesPlannerOptimizer.plan(String.format(Locale.ROOT, """
            from test_all
            | stats count(*) where %s > 0.5
            """, testCase.toQuery()));

        FilterExec filterExec = findFirst(plan, FilterExec.class);
        assertNotNull("Should find FilterExec with pushed vector function", filterExec);
        GreaterThan gt = as(filterExec.condition(), GreaterThan.class);
        FieldAttribute fieldAttr = as(gt.left(), FieldAttribute.class);
        assertThat(fieldAttr.fieldName().string(), equalTo("dense_vector"));
        assertThat(fieldAttr.name(), startsWith(testCase.toFieldAttrName()));
    }

    public void testVectorFunctionsUpdateIntermediateProjections() {
        SimilarityFunctionTestCase testCase = SimilarityFunctionTestCase.random("dense_vector");
        PhysicalPlan plan = allTypesPlannerOptimizer.plan(String.format(Locale.ROOT, """
            from test_all
            | keep *
            | mv_expand keyword
            | eval similarity = %s
            | sort similarity desc, keyword asc
            | limit 1
            """, testCase.toQuery()));

        EvalExec evalExec = findFirst(plan, EvalExec.class, e -> e.fields().stream().anyMatch(f -> {
            if (f.name().equals("similarity") && f.child() instanceof FieldAttribute fa) {
                return fa.name().startsWith(testCase.toFieldAttrName());
            }
            return false;
        }));
        assertNotNull("Should find EvalExec with pushed vector function for 'similarity'", evalExec);

        FieldExtractExec fieldExtract = findFirst(
            plan,
            FieldExtractExec.class,
            fe -> fe.attributesToExtract()
                .stream()
                .anyMatch(a -> a instanceof FieldAttribute fa && fa.name().startsWith(testCase.toFieldAttrName()))
        );
        assertNotNull("FieldExtractExec should contain the pushed vector field", fieldExtract);
    }

    public void testVectorFunctionsWithDuplicateFunctions() {
        SimilarityFunctionTestCase testCase1 = SimilarityFunctionTestCase.random("dense_vector");
        SimilarityFunctionTestCase testCase2 = randomValueOtherThan(testCase1, () -> SimilarityFunctionTestCase.random("dense_vector"));
        SimilarityFunctionTestCase testCase3 = randomValueOtherThanMany(
            tc -> (tc.equals(testCase1) || tc.equals(testCase2)),
            () -> SimilarityFunctionTestCase.random("dense_vector")
        );

        // The SORT ensures all EVALs end up inside the data-node fragment.
        PhysicalPlan plan = allTypesPlannerOptimizer.plan(
            String.format(
                Locale.ROOT,
                """
                    from test_all
                    | eval s1 = %s, s2 = %s * 2 / 3
                    | where %s + 5 + %s > 0
                    | eval r2 = %s + %s
                    | sort s1 desc
                    | limit 10
                    | keep s1, s2, r2
                    """,
                testCase1.toQuery(),
                testCase1.toQuery(),
                testCase1.toQuery(),
                testCase2.toQuery(),
                testCase2.toQuery(),
                testCase3.toQuery()
            )
        );

        List<FieldAttribute> allPushed = findAllPushedFields(plan);
        assertThat("Three distinct vector functions should produce three pushed fields", allPushed, hasSize(3));
    }

    // ---- Aggregate Metric Double tests ----

    public void testAggregateMetricDouble() {
        PhysicalPlan plan = tsPlannerOptimizer.plan(
            "FROM k8s-downsampled | STATS m = min(network.eth0.tx)",
            new EsqlTestUtils.TestSearchStats()
        );

        List<FieldAttribute> pushed = findPushedFields(plan, "network.eth0.tx", BlockLoaderFunctionConfig.Function.AMD_MIN);
        assertThat(pushed, hasSize(1));
    }

    public void testAggregateMetricDoubleWithAvgAndOtherFunctions() {
        PhysicalPlan plan = tsPlannerOptimizer.plan("""
            from k8s-downsampled
            | STATS s = sum(network.eth0.tx), a = avg(network.eth0.tx)
            """, new EsqlTestUtils.TestSearchStats());

        List<FieldAttribute> sumPushed = findPushedFields(plan, "network.eth0.tx", BlockLoaderFunctionConfig.Function.AMD_SUM);
        List<FieldAttribute> countPushed = findPushedFields(plan, "network.eth0.tx", BlockLoaderFunctionConfig.Function.AMD_COUNT);
        assertThat(sumPushed, hasSize(1));
        assertThat(countPushed, hasSize(1));
    }

    public void testAggregateMetricDoubleTSCommand() {
        PhysicalPlan plan = tsPlannerOptimizer.plan("""
            TS k8s-downsampled |
            STATS m = max(max_over_time(network.eth0.tx)),
                  c = count(count_over_time(network.eth0.tx)),
                  a = avg(avg_over_time(network.eth0.tx))
            BY pod, time_bucket = BUCKET(@timestamp,5minute)
            """, new EsqlTestUtils.TestSearchStats());

        List<FieldAttribute> maxPushed = findPushedFields(plan, "network.eth0.tx", BlockLoaderFunctionConfig.Function.AMD_MAX);
        List<FieldAttribute> countPushed = findPushedFields(plan, "network.eth0.tx", BlockLoaderFunctionConfig.Function.AMD_COUNT);
        List<FieldAttribute> sumPushed = findPushedFields(plan, "network.eth0.tx", BlockLoaderFunctionConfig.Function.AMD_SUM);
        assertThat(maxPushed, hasSize(1));
        assertThat(countPushed, hasSize(1));
        assertThat(sumPushed, hasSize(1));
    }

    // ---- Reduction plan tests ----

    public void testReductionPlanForTopNWithPushedDownFunctions() {
        assumeTrue("Node reduction must be enabled", EsqlCapabilities.Cap.ENABLE_REDUCE_NODE_LATE_MATERIALIZATION.isEnabled());
        PhysicalPlan plan = allTypesPlannerOptimizer.plan("""
            FROM test_all
            | EVAL score = V_DOT_PRODUCT(dense_vector, [1.0, 2.0, 3.0])
            | SORT integer DESC
            | LIMIT 10
            | KEEP text, score
            """);

        EvalExec evalExec = findFirst(plan, EvalExec.class, e -> e.fields().stream().anyMatch(f -> {
            if (f.name().equals("score") && f.child() instanceof FieldAttribute fa) {
                return fa.name().startsWith("$$dense_vector$V_DOT_PRODUCT$");
            }
            return false;
        }));
        assertNotNull("Should find EvalExec with pushed V_DOT_PRODUCT for 'score'", evalExec);
    }

    public void testReductionPlanForTopNWithPushedDownFunctionsInOrder() {
        assumeTrue("Node reduction must be enabled", EsqlCapabilities.Cap.ENABLE_REDUCE_NODE_LATE_MATERIALIZATION.isEnabled());
        PhysicalPlan plan = allTypesPlannerOptimizer.plan("""
            FROM test_all
            | EVAL fieldLength = LENGTH(text)
            | SORT fieldLength DESC
            | LIMIT 10
            | KEEP text, fieldLength
            """);

        EvalExec evalExec = findFirst(plan, EvalExec.class, e -> e.fields().stream().anyMatch(f -> {
            if (f.name().equals("fieldLength") && f.child() instanceof FieldAttribute fa) {
                return fa.name().startsWith("$$text$LENGTH$");
            }
            return false;
        }));
        assertNotNull("Should find EvalExec with pushed LENGTH for 'fieldLength'", evalExec);
    }

    // ---- Vector similarity below the cut ----

    public void testSimilarityAfterASortReadsTheLoader() {
        PhysicalPlan plan = afterCutPlanner().plan("""
            FROM test_all
            | SORT integer DESC
            | LIMIT 10
            | EVAL score = V_DOT_PRODUCT(dense_vector, [1.0, 2.0, 3.0])
            | KEEP score
            """);

        assertThat(findPushedFields(plan, "dense_vector", BlockLoaderFunctionConfig.Function.V_DOT_PRODUCT), hasSize(1));
        assertThat(findExtracted(plan, "dense_vector"), is(empty()));
        assertNoSimilarityEvaluator(plan);
    }

    /** The node reduce driver scores the rows its {@code TopN} keeps, in the loader, and the data drivers do not score. */
    public void testSimilarityInTheNodeReduceReadsTheLoader() {
        Configuration configuration = afterCutConfiguration();
        PhysicalPlan distributed = afterCutPlanner().distributedPlan("""
            FROM test_all
            | SORT integer DESC
            | LIMIT 10
            | EVAL score = V_DOT_PRODUCT(dense_vector, [1.0, 2.0, 3.0])
            | KEEP score
            """);
        ExchangeExec exchange = EsqlTestUtils.singleValue(distributed.collect(ExchangeExec.class));
        var sink = new ExchangeSinkExec(exchange.source(), exchange.output(), false, exchange.child());
        var reduction = ComputeService.reductionPlan(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(false),
            configuration,
            configuration.newFoldContext(),
            sink,
            true,
            true,
            null
        );

        reduction.dataNodePlan().forEachExpressionDown(DotProduct.class, e -> fail("a data driver scores the rows"));
        PhysicalPlan reducePlan = PlannerUtils.pushToFieldLoading(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(false),
            configuration,
            configuration.newFoldContext(),
            reduction.nodeReducePlan(),
            0,
            EsqlTestUtils.TEST_SEARCH_STATS
        );
        assertThat(
            "the vector is not counted once the loader scores",
            reducePlan.collect(TopNExec.class).getFirst().estimatedRowSize(),
            lessThan(reduction.nodeReducePlan().collect(TopNExec.class).getFirst().estimatedRowSize())
        );

        assertThat(findPushedFields(reducePlan, "dense_vector", BlockLoaderFunctionConfig.Function.V_DOT_PRODUCT), hasSize(1));
        assertThat(findExtracted(reducePlan, "dense_vector"), is(empty()));
        assertNoSimilarityEvaluator(reducePlan);
    }

    public void testSimilarityInAFilterAfterALimitReadsTheLoader() {
        PhysicalPlan plan = afterCutPlanner().plan("""
            FROM test_all
            | SORT integer DESC
            | LIMIT 10
            | WHERE V_DOT_PRODUCT(dense_vector, [1.0, 2.0, 3.0]) > 0
            | KEEP integer
            """);

        assertThat(findPushedFields(plan, "dense_vector", BlockLoaderFunctionConfig.Function.V_DOT_PRODUCT), hasSize(1));
        assertThat(findExtracted(plan, "dense_vector"), is(empty()));
        assertNoSimilarityEvaluator(plan);
    }

    private static Configuration afterCutConfiguration() {
        return EsqlTestUtils.configuration(
            new QueryPragmas(Settings.builder().put(QueryPragmas.EVALUATE_ON_DATA_NODES.getKey(), true).build())
        );
    }

    private TestPlannerOptimizer afterCutPlanner() {
        Configuration onDataNodes = afterCutConfiguration();
        Analyzer analyzer = EsqlTestUtils.analyzer()
            .configuration(onDataNodes)
            .addIndex("test_all", "mapping-all-types.json")
            .buildAnalyzer();
        return new TestPlannerOptimizer(onDataNodes, analyzer);
    }

    private static void assertNoSimilarityEvaluator(PhysicalPlan plan) {
        plan.forEachExpressionDown(DotProduct.class, e -> fail("the similarity is evaluated instead of being read by the loader"));
    }

    // ---- NESTED_ANY test ----

    public void testLengthInsideNestedAnyIsNotPushed() {
        PhysicalPlan plan = nestedPlannerOptimizer().plan("FROM ne | WHERE NESTED_ANY(LENGTH(items.sku) > 3)");

        FilterExec filter = findFirst(plan, FilterExec.class);
        NestedPredicate predicate = as(filter.condition(), NestedPredicate.class);
        assertThat(predicate.body().references(), equalTo(AttributeSet.of(predicate.inputs())));
        assertThat(findAllPushedFields(plan), is(empty()));
    }

    public void testGeohashInsideNestedAnyIsNotPushedOrReadFromDocValues() {
        PhysicalPlan plan = nestedPlannerOptimizer().plan(
            "FROM ne | EVAL h = NESTED_ANY(ST_GEOHASH(items.loc, 3) IS NOT NULL) | KEEP id, h"
        );

        EvalExec eval = findFirst(plan, EvalExec.class);
        NestedPredicate predicate = as(eval.fields().getFirst().child(), NestedPredicate.class);
        assertThat(predicate.body().references(), equalTo(AttributeSet.of(predicate.inputs())));
        List<SpatialDocValuesFunction> spatial = new ArrayList<>();
        predicate.body().forEachDown(SpatialDocValuesFunction.class, spatial::add);
        assertThat(spatial, hasSize(1));
        assertThat(spatial.getFirst().spatialDocValues(), is(false));
        assertThat(findAllPushedFields(plan), is(empty()));
    }

    private TestPlannerOptimizer nestedPlannerOptimizer() {
        assumeTrue("NESTED_ANY needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        return new TestPlannerOptimizer(
            config,
            nestedAnalyzer(DataType.DataTypesTransportVersions.ESQL_NESTED_DATA_TYPE).configuration(config).buildAnalyzer()
        );
    }

    // ---- Fork test ----

    public void testPushableFunctionsInFork() {
        // In the physical plan, fork branch EVALs end up above the exchange
        // boundary (coordinator side), so the local physical optimizer does
        // not see them and cannot push. The data node fragment only contains
        // the raw field extraction. This verifies the plan still builds
        // correctly and the un-pushed expressions are preserved.
        PhysicalPlan plan = allTypesPlannerOptimizer.plan("""
            from test_all
            | eval u = v_cosine(dense_vector, [4, 5, 6])
            | fork
                (eval s = length(text) | keep s, u, keyword)
                (eval t = v_dot_product(dense_vector, [1, 2, 3]) | keep t, u, keyword)
            | eval x = length(keyword)
            """);

        // The LENGTH(keyword) eval above the fork stays as a raw Length function.
        EvalExec topEval = findFirst(plan, EvalExec.class, e -> e.fields().stream().anyMatch(f -> {
            return f.name().equals("x") && f.child() instanceof Length;
        }));
        assertNotNull("LENGTH(keyword) above fork should remain as Length", topEval);

        MergeExec mergeExec = findFirst(plan, MergeExec.class);
        assertNotNull("Plan should contain a MergeExec for fork", mergeExec);
    }

    // ---- Subquery test ----

    public void testPushableFunctionsInSubqueries() {
        PhysicalPlan plan = allTypesPlannerOptimizer.plan("""
            from test_all, (from test_all | eval s = length(text) | keep s)
            | eval t = v_dot_product(dense_vector, [1, 2, 3])
            | keep s, t
            """);

        boolean foundDotProductAboveUnion = false;
        for (EvalExec node : collectNodes(plan, EvalExec.class)) {
            for (Alias field : node.fields()) {
                if (field.name().equals("t") && field.child() instanceof DotProduct) {
                    foundDotProductAboveUnion = true;
                }
            }
        }
        assertTrue("v_dot_product above union should NOT be pushed (multiple sources)", foundDotProductAboveUnion);

        List<FieldAttribute> textLengthPushed = findPushedFields(plan, "text", BlockLoaderFunctionConfig.Function.LENGTH);
        assertThat("LENGTH(text) in subquery should be pushed", textLengthPushed, hasSize(1));
    }

    // ---- field_extract into DISSECT / GROK input (RegexExtractExec) ----

    public void testFieldExtractInDissect() {
        assumeTrue("field_extract must be part of this build", FieldExtract.isFnFieldExtractCapabilityMet());
        // The trailing SORT/LIMIT pushes the DISSECT into the data-node fragment where the rule runs. The DISSECT
        // input is field_extract(data, "host.name"); it must fuse into a keyed sub-field load rather than survive
        // as a per-row evaluator feeding the RegexExtractExec.
        PhysicalPlan plan = flattenedPlannerOptimizer.plan("""
            FROM test
            | DISSECT field_extract(data, "host.name") "%{a} %{b}"
            | SORT id
            | LIMIT 10
            | KEEP a, b
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "data", BlockLoaderFunctionConfig.Function.EXTRACT_FLATTENED_SUBFIELD);
        assertThat("field_extract feeding DISSECT should fuse", pushed, hasSize(1));

        RegexExtractExec dissect = findFirst(plan, RegexExtractExec.class);
        assertNotNull("Should find a RegexExtractExec (DISSECT)", dissect);
        FieldAttribute input = as(dissect.inputExpression(), FieldAttribute.class);
        assertThat(
            as(input.field(), FunctionEsField.class).functionConfig().function(),
            is(BlockLoaderFunctionConfig.Function.EXTRACT_FLATTENED_SUBFIELD)
        );
    }

    public void testFieldExtractInGrok() {
        assumeTrue("field_extract must be part of this build", FieldExtract.isFnFieldExtractCapabilityMet());
        PhysicalPlan plan = flattenedPlannerOptimizer.plan("""
            FROM test
            | GROK field_extract(data, "host.name") "%{WORD:a}"
            | SORT id
            | LIMIT 10
            | KEEP a
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "data", BlockLoaderFunctionConfig.Function.EXTRACT_FLATTENED_SUBFIELD);
        assertThat("field_extract feeding GROK should fuse", pushed, hasSize(1));
    }

    // ---- field_extract into URI_PARTS / REGISTERED_DOMAIN / USER_AGENT / IP_LOCATION input (CompoundOutputEvalExec) ----

    public void testFieldExtractInUriParts() {
        assumeTrue("field_extract must be part of this build", FieldExtract.isFnFieldExtractCapabilityMet());
        assumeTrue("URI_PARTS must be enabled", EsqlCapabilities.Cap.URI_PARTS_COMMAND.isEnabled());
        // URI_PARTS (a CompoundOutputEvalExec) carries its parsed value in input(); the field_extract there must fuse
        // into a keyed sub-field load rather than survive as a per-row evaluator feeding the command.
        PhysicalPlan plan = flattenedPlannerOptimizer.plan("""
            FROM test
            | URI_PARTS p = field_extract(data, "host.name")
            | SORT id
            | LIMIT 10
            | KEEP p.domain
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "data", BlockLoaderFunctionConfig.Function.EXTRACT_FLATTENED_SUBFIELD);
        assertThat("field_extract feeding URI_PARTS should fuse", pushed, hasSize(1));

        CompoundOutputEvalExec command = findFirst(plan, CompoundOutputEvalExec.class);
        assertNotNull("Should find a CompoundOutputEvalExec (URI_PARTS)", command);
        FieldAttribute input = as(command.input(), FieldAttribute.class);
        assertThat(
            as(input.field(), FunctionEsField.class).functionConfig().function(),
            is(BlockLoaderFunctionConfig.Function.EXTRACT_FLATTENED_SUBFIELD)
        );
    }

    public void testFieldExtractInRegisteredDomain() {
        assumeTrue("field_extract must be part of this build", FieldExtract.isFnFieldExtractCapabilityMet());
        assumeTrue("REGISTERED_DOMAIN must be enabled", EsqlCapabilities.Cap.REGISTERED_DOMAIN_COMMAND.isEnabled());
        PhysicalPlan plan = flattenedPlannerOptimizer.plan("""
            FROM test
            | REGISTERED_DOMAIN rd = field_extract(data, "host.name")
            | SORT id
            | LIMIT 10
            | KEEP rd.domain
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "data", BlockLoaderFunctionConfig.Function.EXTRACT_FLATTENED_SUBFIELD);
        assertThat("field_extract feeding REGISTERED_DOMAIN should fuse", pushed, hasSize(1));
    }

    public void testFieldExtractInUserAgent() {
        assumeTrue("field_extract must be part of this build", FieldExtract.isFnFieldExtractCapabilityMet());
        assumeTrue("USER_AGENT must be enabled", EsqlCapabilities.Cap.USER_AGENT_COMMAND.isEnabled());
        PhysicalPlan plan = flattenedPlannerOptimizer.plan("""
            FROM test
            | USER_AGENT ua = field_extract(data, "host.name")
            | SORT id
            | LIMIT 10
            | KEEP ua.name
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "data", BlockLoaderFunctionConfig.Function.EXTRACT_FLATTENED_SUBFIELD);
        assertThat("field_extract feeding USER_AGENT should fuse", pushed, hasSize(1));
    }

    public void testFieldExtractInIpLocation() {
        assumeTrue("field_extract must be part of this build", FieldExtract.isFnFieldExtractCapabilityMet());
        assumeTrue("IP_LOCATION must be enabled", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        // IP_LOCATION is an IpLocationExec, a subclass of CompoundOutputEvalExec, so it also carries its lookup key
        // in input(); the field_extract there must fuse into a keyed sub-field load rather than survive as a per-row
        // evaluator feeding the command.
        PhysicalPlan plan = flattenedPlannerOptimizer.plan("""
            FROM test
            | IP_LOCATION g = field_extract(data, "host.name")
            | SORT id
            | LIMIT 10
            | KEEP g.city_name
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "data", BlockLoaderFunctionConfig.Function.EXTRACT_FLATTENED_SUBFIELD);
        assertThat("field_extract feeding IP_LOCATION should fuse", pushed, hasSize(1));

        IpLocationExec command = findFirst(plan, IpLocationExec.class);
        assertNotNull("Should find an IpLocationExec (IP_LOCATION)", command);
        FieldAttribute input = as(command.input(), FieldAttribute.class);
        assertThat(
            as(input.field(), FunctionEsField.class).functionConfig().function(),
            is(BlockLoaderFunctionConfig.Function.EXTRACT_FLATTENED_SUBFIELD)
        );
    }

    // ---- field_extract into a full-text function (must fuse the loader but stay a runtime match) ----

    public void testFieldExtractIntoMatchPhraseFusesButStaysRuntime() {
        assumeTrue("field_extract must be part of this build", FieldExtract.isFnFieldExtractCapabilityMet());
        assumeTrue("match_phrase must be enabled", EsqlCapabilities.Cap.MATCH_PHRASE_FUNCTION.isEnabled());
        // MATCH_PHRASE over a flattened field_extract: the field_extract must fuse into a keyed sub-field load
        // (EXTRACT_FLATTENED_SUBFIELD), but MATCH_PHRASE itself has no indexed Lucene field behind the fused value,
        // so it must run at runtime (isRuntimeSearch) rather than being pushed to Lucene.
        PhysicalPlan plan = flattenedPlannerOptimizer.plan("""
            FROM test
            | WHERE MATCH_PHRASE(field_extract(data, "host.name"), "some host")
            | SORT id
            | LIMIT 10
            | KEEP id
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "data", BlockLoaderFunctionConfig.Function.EXTRACT_FLATTENED_SUBFIELD);
        assertThat("field_extract feeding MATCH_PHRASE should fuse", pushed, hasSize(1));

        List<MatchPhrase> matchPhrases = new ArrayList<>();
        plan.forEachExpressionDown(MatchPhrase.class, matchPhrases::add);
        assertThat("MATCH_PHRASE must survive as a runtime expression, not be pushed to Lucene", matchPhrases, hasSize(1));
        MatchPhrase matchPhrase = matchPhrases.get(0);

        // Its field argument is the fused field_extract, backed by a FunctionEsField carrying EXTRACT_FLATTENED_SUBFIELD.
        FieldAttribute field = as(matchPhrase.field(), FieldAttribute.class);
        assertThat(
            as(field.field(), FunctionEsField.class).functionConfig().function(),
            is(BlockLoaderFunctionConfig.Function.EXTRACT_FLATTENED_SUBFIELD)
        );
        assertTrue("MATCH_PHRASE over a fused field_extract must run at runtime, not be pushed", matchPhrase.isRuntimeSearch());
    }

    public void testFieldExtractIntoKnnFusesButStaysRuntime() {
        assumeTrue("field_extract must be part of this build", FieldExtract.isFnFieldExtractCapabilityMet());
        // KNN over an inline TO_DENSE_VECTOR of a flattened field_extract: the field_extract fuses into a keyed sub-field
        // load whose FieldAttribute has a synthetic name with no indexed field behind it. KNN must run at runtime; a
        // Lucene knn query on that name would silently match nothing. See https://github.com/elastic/elasticsearch/issues/163402
        // Runtime KNN is rejected when a participating node predates it, so pin the minimum version to one that supports it.
        Analyzer analyzer = EsqlTestUtils.analyzer()
            .configuration(config)
            .addIndex("test", "mapping-flattened_keyed.json")
            .minimumTransportVersion(randomVersionSupporting(Knn.ESQL_KNN_RUNTIME_FIELD))
            .buildAnalyzer();
        PhysicalPlan plan = new TestPlannerOptimizer(config, analyzer).plan("""
            FROM test
            | WHERE KNN(TO_DENSE_VECTOR(field_extract(data, "h")), [64, 0, 0], {"similarity": 0.9})
            | SORT id
            | LIMIT 10
            | KEEP id
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "data", BlockLoaderFunctionConfig.Function.EXTRACT_FLATTENED_SUBFIELD);
        assertThat("field_extract feeding KNN should fuse", pushed, hasSize(1));

        List<Knn> knns = new ArrayList<>();
        plan.forEachExpressionDown(Knn.class, knns::add);
        assertThat("KNN must survive as a runtime expression, not be pushed to Lucene", knns, hasSize(1));
        Knn knn = knns.get(0);

        // Its field argument is TO_DENSE_VECTOR over the fused field_extract.
        ToDenseVector toDenseVector = as(knn.field(), ToDenseVector.class);
        FieldAttribute field = as(toDenseVector.field(), FieldAttribute.class);
        assertThat(
            as(field.field(), FunctionEsField.class).functionConfig().function(),
            is(BlockLoaderFunctionConfig.Function.EXTRACT_FLATTENED_SUBFIELD)
        );
        assertTrue("KNN over TO_DENSE_VECTOR of a fused field_extract must run at runtime, not be pushed", knn.isRuntimeSearch());
    }

    public void testLengthIntoMatchFusesButStaysRuntime() {
        // LENGTH fuses into the field load like field_extract above, and the fused value has no indexed Lucene field
        // behind it either, so MATCH must still run at runtime.
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | WHERE MATCH(LENGTH(last_name), 5)
            | SORT emp_no
            | LIMIT 10
            | KEEP emp_no
            """);

        List<FieldAttribute> pushed = findPushedFields(plan, "last_name", BlockLoaderFunctionConfig.Function.LENGTH);
        assertThat("LENGTH feeding MATCH should fuse", pushed, hasSize(1));

        List<Match> matches = new ArrayList<>();
        plan.forEachExpressionDown(Match.class, matches::add);
        assertThat("MATCH must survive as a runtime expression, not be pushed to Lucene", matches, hasSize(1));

        Match match = matches.get(0);
        FieldAttribute field = as(match.field(), FieldAttribute.class);
        assertThat(as(field.field(), FunctionEsField.class).functionConfig().function(), is(BlockLoaderFunctionConfig.Function.LENGTH));
        assertTrue("MATCH over a fused LENGTH must run at runtime, not be pushed", match.isRuntimeSearch());
    }

    // ---- field_extract into a function that requires an exact string argument ----

    public void testFieldExtractIntoExactStringArgumentIsFused() {
        assumeTrue("field_extract must be part of this build", FieldExtract.isFnFieldExtractCapabilityMet());
        // DATE_UNIT_COUNT type-checks its unit arguments with isStringAndExact. A fused field_extract produces an
        // attribute backed by a FunctionEsField, which reports itself as exact (its value is a keyword extracted by
        // the block loader), so DATE_UNIT_COUNT stays resolved after fusion and both field_extract invocations fuse.
        // Pushdown exactness is decoupled from type-check exactness, so this no longer leaves the plan unresolved.
        PhysicalPlan plan = flattenedPlannerOptimizer.plan("""
            FROM test
            | EVAL n = DATE_UNIT_COUNT(field_extract(data, "to"), field_extract(data, "from"), "2024-01-01T00:00:00Z"::datetime)
            | SORT id
            | KEEP n
            """);

        // Both field_extract(data, "to") and field_extract(data, "from") fuse into the data field load.
        List<FieldAttribute> pushed = findPushedFields(plan, "data", BlockLoaderFunctionConfig.Function.EXTRACT_FLATTENED_SUBFIELD);
        assertThat("both field_extract invocations feeding DATE_UNIT_COUNT should fuse", pushed, hasSize(2));

        // The whole point of decoupling: fusion must not invalidate an expression that resolved during analysis.
        assertResolved(plan);
    }

    // ---- MV_MAX / MV_MIN fused into an argument that is type-checked as exact ----

    public void testMvMaxIntoIpPrefixIsFused() {
        // IP_PREFIX type-checks its address with isIPAndExact. The fused MV_MAX(ip) is backed by a FunctionEsField, which
        // reports itself as exact, so x stays resolved and the WHERE that reads it still finds it.
        PhysicalPlan plan = allTypesPlannerOptimizer.plan("""
            FROM test_all
            | EVAL x = IP_PREFIX(MV_MAX(ip), 13, 70)
            | WHERE x IS NOT NULL
            | SORT long
            | KEEP x
            """);

        assertThat(findPushedFields(plan, "ip", BlockLoaderFunctionConfig.Function.MV_MAX), hasSize(1));
        assertResolved(plan);
    }

    public void testMvMaxInWhereIntoIpPrefixIsFused() {
        PhysicalPlan plan = allTypesPlannerOptimizer.plan("""
            FROM test_all
            | WHERE IP_PREFIX(MV_MAX(ip), 13, 70) IS NOT NULL
            | SORT long
            | KEEP long
            """);

        assertThat(findPushedFields(plan, "ip", BlockLoaderFunctionConfig.Function.MV_MAX), hasSize(1));
        assertResolved(plan);
    }

    public void testMvMaxAndMvMinIntoNetworkDirectionAreFused() {
        PhysicalPlan plan = allTypesPlannerOptimizer.plan("""
            FROM test_all
            | EVAL d = NETWORK_DIRECTION(MV_MAX(ip), MV_MIN(ip), "10.0.0.0/8")
            | WHERE d == "internal"
            | SORT long
            | KEEP d
            """);

        assertThat(findPushedFields(plan, "ip", BlockLoaderFunctionConfig.Function.MV_MAX), hasSize(1));
        assertThat(findPushedFields(plan, "ip", BlockLoaderFunctionConfig.Function.MV_MIN), hasSize(1));
        assertResolved(plan);
    }

    public void testMvMaxIntoInOverLongIsFused() {
        // IN checks a non-string value with EsqlTypeResolutions.isExact, which reads the same exactness as the IP functions.
        PhysicalPlan plan = allTypesPlannerOptimizer.plan("""
            FROM test_all
            | EVAL x = MV_MAX(long) IN (1, 2)
            | WHERE x
            | SORT integer
            | KEEP x
            """);

        assertThat(findPushedFields(plan, "long", BlockLoaderFunctionConfig.Function.MV_MAX), hasSize(1));
        assertResolved(plan);
    }

    public void testMvMaxThroughUserAgentAndLimitByIsFused() {
        assumeTrue("USER_AGENT must be enabled", EsqlCapabilities.Cap.USER_AGENT_COMMAND.isEnabled());
        assumeTrue("LIMIT BY must be enabled", EsqlCapabilities.Cap.ESQL_LIMIT_BY.isEnabled());
        // The shape this was first reported with: USER_AGENT reads the alias over the fused MV_MAX.
        PhysicalPlan plan = allTypesPlannerOptimizer.plan("""
            FROM test_all
            | EVAL t = TO_STRING(NETWORK_DIRECTION(MV_MAX(ip), IP_PREFIX(ip, 13, 70), "10.0.0.0/8"))
            | USER_AGENT ua = t
            | LIMIT 3 BY ua.name, ua.os.version
            | KEEP ua.name, ua.os.version
            """);

        assertThat(findPushedFields(plan, "ip", BlockLoaderFunctionConfig.Function.MV_MAX), hasSize(1));
        assertResolved(plan);
    }

    // ---- Lookup join test (Primaries check) ----

    public void testPushDownFunctionsLookupJoin() {
        // The SORT ensures the evals below are in the data-node fragment.
        PhysicalPlan plan = plannerOptimizer.plan("""
            from test
            | eval s = length(first_name)
            | rename languages AS language_code
            | keep s, language_code, last_name
            | lookup join languages_lookup ON language_code
            | eval t = length(last_name)
            | eval u = length(language_name)
            | sort language_code
            | limit 10
            """);

        // "s" (LENGTH(first_name)) is below the join — SHOULD be pushed
        List<FieldAttribute> firstNamePushed = findPushedFields(plan, "first_name", BlockLoaderFunctionConfig.Function.LENGTH);
        assertThat("LENGTH(first_name) below join should be pushed", firstNamePushed, hasSize(1));

        // "t" (LENGTH(last_name)) and "u" (LENGTH(language_name)) are above
        // the join. Because the Primaries check detects multiple sources above
        // the join (main + lookup), these should NOT be pushed.
        LookupJoinExec lookupJoin = findFirst(plan, LookupJoinExec.class);
        assertNotNull("Plan should contain a LookupJoinExec", lookupJoin);

        // Verify that LENGTH expressions above the join are not pushed
        boolean foundUnpushedAboveJoin = false;
        for (EvalExec node : collectNodes(plan, EvalExec.class)) {
            for (Alias field : node.fields()) {
                if ((field.name().equals("t") || field.name().equals("u")) && field.child() instanceof Length) {
                    foundUnpushedAboveJoin = true;
                }
            }
        }
        assertTrue("LENGTH(last_name) and/or LENGTH(language_name) above join should remain as Length", foundUnpushedAboveJoin);
    }

    // ---- Helpers ----

    private record SimilarityFunctionTestCase(String esqlFunction, String fieldName, float[] vector, String functionName) {

        public String toQuery() {
            String params = randomBoolean() ? fieldName + ", " + Arrays.toString(vector) : Arrays.toString(vector) + ", " + fieldName;
            return esqlFunction + "(" + params + ")";
        }

        public String toFieldAttrName() {
            return "$$" + fieldName + "$" + functionName;
        }

        public static SimilarityFunctionTestCase random(String fieldName) {
            float[] vector = new float[] { randomFloat(), randomFloat(), randomFloat() };
            return switch (randomInt(4)) {
                case 0 -> new SimilarityFunctionTestCase("v_dot_product", fieldName, vector, "V_DOT_PRODUCT");
                case 1 -> new SimilarityFunctionTestCase("v_cosine", fieldName, vector, "V_COSINE");
                case 2 -> new SimilarityFunctionTestCase("v_l1_norm", fieldName, vector, "V_L1NORM");
                case 3 -> new SimilarityFunctionTestCase("v_l2_norm", fieldName, vector, "V_L2NORM");
                case 4 -> new SimilarityFunctionTestCase("v_hamming", fieldName, vector, "V_HAMMING");
                default -> throw new IllegalStateException("Unexpected value");
            };
        }
    }

    private Attribute assertLengthPushdown(Expression e, String fieldName) {
        FieldAttribute attr = as(e, FieldAttribute.class);
        assertThat(attr.name(), startsWith("$$" + fieldName + "$LENGTH$"));
        FunctionEsField field = as(attr.field(), FunctionEsField.class);
        assertThat(field.functionConfig().function(), is(BlockLoaderFunctionConfig.Function.LENGTH));
        assertThat(field.getName(), equalTo(fieldName));
        return attr;
    }

    private Attribute assertRoundToPushdown(Expression e, String fieldName) {
        FieldAttribute attr = as(e, FieldAttribute.class);
        assertThat(attr.name(), startsWith("$$" + fieldName + "$ROUND_TO$"));
        FunctionEsField field = as(attr.field(), FunctionEsField.class);
        assertThat(field.functionConfig().function(), is(BlockLoaderFunctionConfig.Function.ROUND_TO));
        assertThat(field.getName(), equalTo(fieldName));
        return attr;
    }

    private List<FieldAttribute> findPushedFields(PhysicalPlan plan, String fieldName, BlockLoaderFunctionConfig.Function function) {
        List<FieldAttribute> result = new ArrayList<>();
        plan.forEachDown(PhysicalPlan.class, node -> {
            node.forEachExpressionDown(FieldAttribute.class, fa -> {
                if (fa.field() instanceof FunctionEsField fef
                    && fef.functionConfig().function() == function
                    && fa.fieldName().string().equals(fieldName)) {
                    if (result.stream().noneMatch(existing -> existing.name().equals(fa.name()))) {
                        result.add(fa);
                    }
                }
            });
        });
        return result;
    }

    /** The plain loads of {@code fieldName}: extracted for its values, not through a pushed function. */
    private List<Attribute> findExtracted(PhysicalPlan plan, String fieldName) {
        List<Attribute> result = new ArrayList<>();
        plan.forEachDown(FieldExtractExec.class, extract -> {
            for (Attribute attr : extract.attributesToExtract()) {
                if (attr instanceof FieldAttribute fa
                    && fa.field() instanceof FunctionEsField == false
                    && fa.fieldName().string().equals(fieldName)) {
                    result.add(attr);
                }
            }
        });
        return result;
    }

    private static void assertResolved(PhysicalPlan plan) {
        plan.forEachExpressionDown(Expression.class, e -> assertThat("plan must stay resolved after fusion", e.resolved(), is(true)));
    }

    private List<FieldAttribute> findAllPushedFields(PhysicalPlan plan) {
        List<FieldAttribute> result = new ArrayList<>();
        plan.forEachDown(PhysicalPlan.class, node -> {
            node.forEachExpressionDown(FieldAttribute.class, fa -> {
                if (fa.field() instanceof FunctionEsField) {
                    if (result.stream().noneMatch(existing -> existing.name().equals(fa.name()))) {
                        result.add(fa);
                    }
                }
            });
        });
        return result;
    }

    @SuppressWarnings("unchecked")
    private <T extends PhysicalPlan> T findFirst(PhysicalPlan plan, Class<T> type) {
        return findFirst(plan, type, t -> true);
    }

    @SuppressWarnings("unchecked")
    private <T extends PhysicalPlan> T findFirst(PhysicalPlan plan, Class<T> type, java.util.function.Predicate<T> predicate) {
        Holder<T> holder = new Holder<>();
        plan.forEachDown(type, node -> {
            if (holder.get() == null && predicate.test(node)) {
                holder.set(node);
            }
        });
        return holder.get();
    }

    private <T extends PhysicalPlan> List<T> collectNodes(PhysicalPlan plan, Class<T> type) {
        List<T> result = new ArrayList<>();
        plan.forEachDown(type, result::add);
        return result;
    }

    private static SearchStats tsSearchStats() {
        return new EsqlTestUtils.TestSearchStats() {
            @Override
            public Map<ShardId, IndexMetadata> targetShards() {
                IndexMetadata indexMetadata = IndexMetadata.builder("k8s")
                    .settings(indexSettings(IndexVersion.current(), 1, 1).put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.name()))
                    .build();
                return Map.of(new ShardId(new Index("k8s", "n/a"), 0), indexMetadata);
            }
        };
    }
}
