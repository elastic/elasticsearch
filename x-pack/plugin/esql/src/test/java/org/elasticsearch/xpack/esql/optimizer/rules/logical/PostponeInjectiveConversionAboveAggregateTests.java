/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.optimizer.LocalLogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalLogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LogicalVerifier;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.rules.PlanConsistencyChecker;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.SampledAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.TopNPreFilter;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.StubRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.mapper.LocalMapper;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.session.Versioned;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.logicalOptimizerContext;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.elasticsearch.xpack.esql.core.type.DataType.BOOLEAN;
import static org.elasticsearch.xpack.esql.core.type.DataType.COUNTER_INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSIGNED_LONG;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Tests for {@link PostponeInjectiveConversionAboveAggregate}: postponing total, element-wise,
 * injective {@code TO_STRING} conversions on {@code STATS BY} keys above {@link Aggregate} while
 * preserving sort pushdowns, {@code SampledAggregate}, {@code TimeSeriesAggregate}, and semantic
 * guards.
 */
public class PostponeInjectiveConversionAboveAggregateTests extends AbstractLogicalPlanOptimizerTests {

    private static final String DATASET_NAME = "vpc_flow";
    private static final String S3_RESOURCE = "s3://bucket/vpc.parquet";

    public PostponeInjectiveConversionAboveAggregateTests(VersionMode versionMode) {
        super(versionMode);
    }

    public void testPostponesEvalToStringIntegerWithSortOnCount() {
        var plan = externalPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport)
            | STATS count = COUNT(*) BY port
            | SORT count DESC
            | LIMIT 10
            """);

        var project = as(plan, Project.class);
        assertThat(Expressions.names(project.projections()), contains("count", "port"));

        var topN = as(project.child(), TopN.class);
        assertThat(Expressions.names(List.of(topN.order().getFirst().child())), contains("count"));

        var postEval = as(topN.child(), Eval.class);
        assertThat(Expressions.names(postEval.fields()), contains("port"));
        assertThat(postEval.fields().getFirst().child(), instanceOf(ToString.class));

        var aggregate = as(postEval.child(), Aggregate.class);
        assertThat(Expressions.names(aggregate.groupings()), contains("dstport"));
        assertThat(Expressions.names(aggregate.aggregates()), contains("count", "dstport"));
        as(aggregate.child(), ExternalRelation.class);
    }

    public void testPostponesNestedStatsByToStringOverIndex() {
        var plan = plan("""
            FROM test
            | STATS c = COUNT(*) BY TO_STRING(languages)
            """);

        var project = as(plan, Project.class);
        assertThat(Expressions.names(project.projections()), contains("c", "TO_STRING(languages)"));

        var postEval = as(project.child(), Eval.class);
        assertThat(Expressions.names(postEval.fields()), contains("TO_STRING(languages)"));

        var limit = as(postEval.child(), Limit.class);
        var aggregate = as(limit.child(), Aggregate.class);
        assertThat(Expressions.names(aggregate.groupings()), contains("languages"));
        assertThat(Expressions.names(aggregate.aggregates()), contains("c", "languages"));
        as(aggregate.child(), EsRelation.class);
    }

    public void testPostponesSupportedExactTypes() {
        for (String col : List.of("dstport", "user_id", "bytes_ul", "ok")) {
            var plan = externalPlan("FROM vpc_flow\n| EVAL k = TO_STRING(" + col + ")\n| STATS c = COUNT(*) BY k");
            var aggregate = singleAggregate(plan);
            assertThat("expected grouping postponed for " + col, Expressions.names(aggregate.groupings()), contains(col));
            assertThat(Expressions.names(aggregate.aggregates()), contains("c", col));
            as(aggregate.child(), ExternalRelation.class);
        }
    }

    public void testPreservesExactOutputAttributeIdOnShadowing() {
        var analyzed = analyzedDatasetPlan("""
            FROM vpc_flow
            | EVAL dstport = TO_STRING(dstport)
            | STATS count = COUNT(*) BY dstport
            """, DATASET_NAME, S3_RESOURCE, externalSchema());
        var originalAgg = singleAggregate(analyzed);
        Attribute originalPortAttr = originalAgg.output().get(1);
        assertThat(originalPortAttr.dataType(), equalTo(KEYWORD));

        var optimized = optimize(analyzed);
        var project = as(optimized, Project.class);
        assertThat(project.output().get(1), equalTo(originalPortAttr));

        var postEval = as(project.child(), Eval.class);
        assertThat(postEval.fields().getFirst().toAttribute(), equalTo(originalPortAttr));

        var limit = as(postEval.child(), Limit.class);
        var aggregate = as(limit.child(), Aggregate.class);
        assertThat(Expressions.names(aggregate.groupings()), contains("dstport"));
        assertThat(aggregate.groupings().getFirst().dataType(), equalTo(INTEGER));
        as(aggregate.child(), ExternalRelation.class);
    }

    public void testProjectsAggregateOutputWhenGroupingShadowsAggregateName() {
        var analyzed = defaultAnalyzer().query("""
            FROM test
            | EVAL k = TO_STRING(languages)
            | STATS k = COUNT(*) BY k
            """);
        var originalAgg = singleAggregate(analyzed);
        assertThat(Expressions.names(originalAgg.aggregates()), contains("k", "k"));
        assertThat(originalAgg.output(), hasSize(1));
        Attribute expectedOutput = originalAgg.output().getFirst();
        assertThat(expectedOutput.dataType(), equalTo(KEYWORD));

        // Direct rule check: Project must use Aggregate.output() and drop the shadowed COUNT(*) attribute.
        var ruleRewritten = new PostponeInjectiveConversionAboveAggregate().apply(analyzed);
        var ruleProject = as(as(ruleRewritten, Limit.class).child(), Project.class);
        assertThat(ruleProject.projections(), contains(expectedOutput));
        assertThat(ruleProject.output(), contains(expectedOutput));
        var ruleEval = as(ruleProject.child(), Eval.class);
        assertThat(Expressions.names(ruleEval.fields()), contains("k"));
        var ruleAgg = as(ruleEval.child(), Aggregate.class);
        assertThat(Expressions.names(ruleAgg.groupings()), contains("languages"));
        assertPlanConsistent(ruleRewritten);
        Failures ruleFailures = LogicalVerifier.INSTANCE.verify(ruleRewritten, analyzed.output());
        assertFalse("expected verified rule plan, got: " + ruleFailures, ruleFailures.hasFailures());

        // End-to-end optimizer check (runs LogicalVerifier inside optimize).
        var optimized = logicalOptimizerWithLatestVersion.optimize(analyzed);
        assertPlanConsistent(optimized);
        Failures optFailures = LogicalVerifier.INSTANCE.verify(optimized, analyzed.output());
        assertFalse("expected verified optimized plan, got: " + optFailures, optFailures.hasFailures());
        assertThat(optimized.output(), contains(expectedOutput));
        assertWarnings("Line 3:9: Field 'k' shadowed by field at line 3:25");
    }

    public void testSkipsShadowedRawGroupingKeyWhenRetainedChildEvalRebindsName() {
        var plan = externalPlan("""
            FROM vpc_flow
            | EVAL p = TO_STRING(dstport), dstport = dstport + 1
            | STATS s = SUM(dstport) BY p
            """);
        assertPlanConsistent(plan);
        var agg = singleAggregate(plan);
        assertThat(Expressions.names(agg.groupings()), contains("p"));
        as(agg.child(), Eval.class);
    }

    public void testSkipsRawGroupingKeyCollidingWithAggregateOutputName() {
        var plan = externalPlan("""
            FROM vpc_flow
            | EVAL p = TO_STRING(dstport)
            | STATS dstport = COUNT(*) BY p
            """);
        assertPlanConsistent(plan);
        var agg = singleAggregate(plan);
        assertThat(Expressions.names(agg.groupings()), contains("p"));
        assertThat(Expressions.names(agg.aggregates()), contains("dstport", "p"));
        as(agg.child(), Eval.class);
    }

    public void testDoesNotCollapseDistinctGroupingsWithSameSource() {
        // Collapsing BY dstport, port or BY p1, p2 into a single grouping key would break multivalued
        // Cartesian-product semantics when dstport holds multiple values.
        var mixed = externalPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport)
            | STATS c = COUNT(*) BY dstport, port
            """);
        var mixedAgg = singleAggregate(mixed);
        assertThat(Expressions.names(mixedAgg.groupings()), contains("dstport", "port"));
        assertThat(Expressions.names(mixedAgg.aggregates()), contains("c", "dstport", "port"));

        var twoAliases = externalPlan("""
            FROM vpc_flow
            | EVAL p1 = TO_STRING(dstport), p2 = TO_STRING(dstport)
            | STATS c = COUNT(*) BY p1, p2
            """);
        var twoAliasesProject = as(twoAliases, Project.class);
        assertThat(Expressions.names(twoAliasesProject.projections()), contains("c", "p1", "p2"));
        var twoAliasesEval = as(twoAliasesProject.child(), Eval.class);
        assertThat(Expressions.names(twoAliasesEval.fields()), contains("p1"));
        var twoAliasesLimit = as(twoAliasesEval.child(), Limit.class);
        var twoAliasesAgg = as(twoAliasesLimit.child(), Aggregate.class);
        assertThat(Expressions.names(twoAliasesAgg.groupings()), contains("dstport", "p2"));
        assertThat(Expressions.names(twoAliasesAgg.aggregates()), contains("c", "dstport", "p2"));
        var twoAliasesChildEval = as(twoAliasesAgg.child(), Eval.class);
        assertThat(Expressions.names(twoAliasesChildEval.fields()), contains("p2"));
    }

    public void testKeepsChildEvalDependenciesWhenPruningPostponedAlias() {
        var sumPlan = externalPlan("""
            FROM vpc_flow
            | EVAL x = dstport + 1, port = TO_STRING(dstport)
            | STATS s = SUM(x) BY port
            """);
        var sumAgg = singleAggregate(sumPlan);
        assertThat(Expressions.names(sumAgg.groupings()), contains("dstport"));
        var sumChildEval = as(sumAgg.child(), Eval.class);
        assertThat(Expressions.names(sumChildEval.fields()), contains("x"));

        var chainedPlan = externalPlan("""
            FROM vpc_flow
            | EVAL a = dstport + 1, port = TO_STRING(a)
            | STATS c = COUNT(*) BY port
            """);
        var chainedAgg = singleAggregate(chainedPlan);
        assertThat(Expressions.names(chainedAgg.groupings()), contains("a"));
        var chainedChildEval = as(chainedAgg.child(), Eval.class);
        assertThat(Expressions.names(chainedChildEval.fields()), contains("a"));
    }

    public void testSkipsUnsupportedConversionsAndTypes() {
        for (String query : List.of(
            "FROM vpc_flow | EVAL k = TO_STRING(dbl) | STATS c = COUNT(*) BY k",
            "FROM vpc_flow | EVAL k = TO_LONG(bytes_ul) | STATS c = COUNT(*) BY k",
            "FROM vpc_flow | EVAL k = TO_LONG(host_kw) | STATS c = COUNT(*) BY k",
            "FROM vpc_flow | EVAL k = TO_STRING(dstport + 1) | STATS c = COUNT(*) BY k"
        )) {
            var agg = singleAggregate(externalPlan(query));
            assertThat("must not postpone: " + query, Expressions.names(agg.groupings()), contains("k"));
            as(agg.child(), Eval.class);
        }

        // NULL, datetime, ip, version, counter, and union types must never match the exact-type whitelist.
        var nullAgg = singleAggregate(plan("FROM test | EVAL n = NULL, k = TO_STRING(n) | STATS c = COUNT(*) BY k"));
        assertThat(Expressions.names(nullAgg.groupings()), contains("k"));

        var typesOpt = new LogicalPlanOptimizer(
            logicalOptimizerContext(
                typesAnalyzer().buildContext().configuration(),
                logicalOptimizerCtx.foldCtx(),
                typesAnalyzer().buildContext().minimumVersion()
            )
        );
        for (String field : List.of("date", "date_nanos", "ip", "version", "float")) {
            var typedPlan = typesOpt.optimize(
                typesAnalyzer().query("FROM types | EVAL k = TO_STRING(" + field + ") | STATS c = COUNT(*) BY k")
            );
            assertThat("must not postpone: " + field, Expressions.names(singleAggregate(typedPlan).groupings()), contains("k"));
        }

        // Direct rule check for COUNTER_INTEGER and UNSUPPORTED (Analyzer rejects TO_STRING(counter_integer) / rewrites union fields).
        for (DataType unsupportedType : List.of(COUNTER_INTEGER, DataType.UNSUPPORTED)) {
            var badAttr = new ReferenceAttribute(Source.EMPTY, "bad", unsupportedType);
            var toStrAlias = new Alias(
                Source.EMPTY,
                "k",
                new ToString(Source.EMPTY, badAttr, typesAnalyzer().buildContext().configuration()),
                new NameId()
            );
            var badEval = new Eval(
                Source.EMPTY,
                new LocalRelation(Source.EMPTY, List.of(badAttr), EmptyLocalSupplier.EMPTY),
                List.of(toStrAlias)
            );
            var badAgg = new Aggregate(
                Source.EMPTY,
                badEval,
                List.of(toStrAlias.toAttribute()),
                List.of(new Alias(Source.EMPTY, "c", new Count(Source.EMPTY, Literal.TRUE), new NameId()), toStrAlias.toAttribute())
            );
            assertThat(new PostponeInjectiveConversionAboveAggregate().apply(badAgg), sameInstance(badAgg));
        }

        var unionOpt = new LogicalPlanOptimizer(
            logicalOptimizerContext(
                unionIndexAnalyzer().buildContext().configuration(),
                logicalOptimizerCtx.foldCtx(),
                unionIndexAnalyzer().buildContext().minimumVersion()
            )
        );
        var unionPlan = unionOpt.optimize(unionIndexAnalyzer().query("""
            FROM union_types_index*
            | EVAL k = TO_STRING(languages)
            | STATS c = COUNT(*) BY k
            """));
        var unionAgg = singleAggregate(unionPlan);
        assertThat(Expressions.names(unionAgg.groupings()), not(contains("languages")));
        assertThat(unionAgg.groupings().getFirst().dataType(), equalTo(KEYWORD));
    }

    public void testSkipsNonPassthroughAggregatesFilteredExpressionsAndIntermediateFilter() {
        var countPort = singleAggregate(externalPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport)
            | STATS n = COUNT(port) BY port
            """));
        assertThat(Expressions.names(countPort.groupings()), contains("port"));

        var valuesPort = singleAggregate(externalPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport)
            | STATS v = VALUES(port) BY port
            """));
        assertThat(Expressions.names(valuesPort.groupings()), contains("port"));
        as(valuesPort.child(), Eval.class);

        var filteredAgg = singleAggregate(externalPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport)
            | STATS c = COUNT(*) WHERE port == "80" BY port
            """));
        assertThat(Expressions.names(filteredAgg.groupings()), contains("port"));
        as(filteredAgg.child(), Eval.class);

        var filterBetween = singleAggregate(externalPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport)
            | WHERE port != "0"
            | STATS c = COUNT(*) BY port
            """));
        assertThat(Expressions.names(filterBetween.groupings()), contains("port"));
        as(filterBetween.child(), Filter.class);
    }

    public void testSkipsTimeSeriesSampledAndInlineStatsAggregates() {
        var analyzed = analyzedDatasetPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport)
            | STATS c = COUNT(*) BY port
            """, DATASET_NAME, S3_RESOURCE, externalSchema());
        var baseAgg = singleAggregate(analyzed);
        var rule = new PostponeInjectiveConversionAboveAggregate();

        var tsAgg = new TimeSeriesAggregate(
            Source.EMPTY,
            baseAgg.child(),
            baseAgg.groupings(),
            baseAgg.aggregates(),
            null,
            null,
            TimeSeriesAggregate.Origin.TS_COMMAND,
            false
        );
        assertThat(rule.apply(tsAgg), sameInstance(tsAgg));

        var sampled = new SampledAggregate(
            Source.EMPTY,
            baseAgg.child(),
            baseAgg.groupings(),
            baseAgg.aggregates(),
            baseAgg.aggregates(),
            new Literal(Source.EMPTY, 0.5, DOUBLE),
            0L
        );
        assertThat(rule.apply(sampled), sameInstance(sampled));

        assumeTrue("requires INLINE STATS command capability", EsqlCapabilities.Cap.INLINE_STATS.isEnabled());
        var inlinePlan = plan("""
            FROM test
            | EVAL k = TO_STRING(languages)
            | INLINE STATS c = COUNT(*) BY k
            """);
        var inlineJoin = as(as(inlinePlan, Limit.class).child(), InlineJoin.class);
        var inlineAgg = as(inlineJoin.right(), Aggregate.class);
        assertThat(Expressions.names(inlineAgg.groupings()), contains("k"));
        as(inlineAgg.child(), StubRelation.class);
    }

    public void testSkipsPrimarySortKeyAboveAggregateToPreserveExternalTopNBlockHash() {
        var sortedPort = externalPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport)
            | STATS c = COUNT(*) BY port
            | SORT port ASC
            | LIMIT 10
            """);
        var topN = as(sortedPort, TopN.class);
        var agg = as(topN.child(), Aggregate.class);
        assertThat(Expressions.names(agg.groupings()), contains("port"));
        as(agg.child(), Eval.class);

        // Multi-key sort: all sort keys resolve to groupings, so every sort key stays in Aggregate.
        var multiKey = externalPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport), ok_str = TO_STRING(ok)
            | STATS c = COUNT(*) BY port, ok_str
            | SORT port ASC, ok_str ASC
            | LIMIT 10
            """);
        var multiTopN = as(multiKey, TopN.class);
        var multiAgg = as(multiTopN.child(), Aggregate.class);
        assertThat(Expressions.names(multiAgg.groupings()), contains("port", "ok_str"));
        as(multiAgg.child(), Eval.class);

        // Mixed sort including an aggregate result cannot use external TopN hash pruning, so conversions postpone.
        var mixedSort = externalPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport), ok_str = TO_STRING(ok)
            | STATS c = COUNT(*) BY port, ok_str
            | SORT port ASC, c DESC
            | LIMIT 10
            """);
        var mixedAgg = singleAggregate(mixedSort);
        assertThat(Expressions.names(mixedAgg.groupings()), contains("dstport", "ok"));
        as(mixedAgg.child(), ExternalRelation.class);

        // Intermediate Project (RENAME) between Aggregate and SORT still resolves sort keys.
        var renamedSort = externalPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport)
            | STATS c = COUNT(*) BY port
            | RENAME port AS p
            | SORT p ASC
            | LIMIT 10
            """);
        var renamedAgg = singleAggregate(renamedSort);
        assertThat(Expressions.names(renamedAgg.groupings()), contains("port"));
        as(renamedAgg.child(), Eval.class);
    }

    public void testPreservesPhysicalPushTopNIntoExternalSourceForCompositeSort() {
        var analyzed = analyzedDatasetPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport), ok_str = TO_STRING(ok)
            | STATS c = COUNT(*) BY port, ok_str
            | SORT port ASC, ok_str ASC
            | LIMIT 10
            """, DATASET_NAME, S3_RESOURCE, externalSchema());
        var logical = logicalOptimizerWithLatestVersion.optimize(analyzed);
        PhysicalPlan localPhysical = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(
                PlannerSettings.DEFAULTS,
                new EsqlFlags(true),
                EsqlTestUtils.TEST_CFG,
                FoldContext.small(),
                EsqlTestUtils.TEST_SEARCH_STATS
            )
        ).localOptimize(LocalMapper.INSTANCE.map(logical));

        List<ExternalSourceExec> sources = new ArrayList<>();
        localPhysical.forEachDown(ExternalSourceExec.class, sources::add);
        assertThat(sources, hasSize(1));
        BlockHash.TopNDef pushedTopN = sources.getFirst().pushedTopN();
        assertNotNull("PushTopNIntoExternalSource must fire for composite grouping sort", pushedTopN);
        assertThat(pushedTopN.sortKeys(), hasSize(2));
        assertThat(pushedTopN.limit(), equalTo(10));

        var singleKeyAnalyzed = analyzedDatasetPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport), ok_str = TO_STRING(ok)
            | STATS c = COUNT(*) BY port, ok_str
            | SORT port ASC
            | LIMIT 10
            """, DATASET_NAME, S3_RESOURCE, externalSchema());
        var singleKeyLogical = logicalOptimizerWithLatestVersion.optimize(singleKeyAnalyzed);
        PhysicalPlan singleKeyLocal = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(
                PlannerSettings.DEFAULTS,
                new EsqlFlags(true),
                EsqlTestUtils.TEST_CFG,
                FoldContext.small(),
                EsqlTestUtils.TEST_SEARCH_STATS
            )
        ).localOptimize(LocalMapper.INSTANCE.map(singleKeyLogical));
        List<ExternalSourceExec> singleKeySources = new ArrayList<>();
        singleKeyLocal.forEachDown(ExternalSourceExec.class, singleKeySources::add);
        assertThat(singleKeySources, hasSize(1));
        BlockHash.TopNDef singleKeyTopN = singleKeySources.getFirst().pushedTopN();
        assertNotNull("PushTopNIntoExternalSource must fire for grouping-only sort even with extra grouping", singleKeyTopN);
        assertThat(singleKeyTopN.sortKeys(), hasSize(1));
        assertThat(singleKeyTopN.limit(), equalTo(10));
    }

    public void testPreservesPhysicalPushTopNIntoExternalSourceThroughRename() {
        // 1. Exact RENAME query through full LogicalPlanOptimizer (CombineProjections folds RENAME into Aggregate)
        // and through a focused optimizer batch without CombineProjections so Project sits between OrderBy and
        // Aggregate when PostponeInjectiveConversionAboveAggregate runs, then HoistProjects lifts it above TopN.
        var renameAnalyzed = analyzedDatasetPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport), ok_str = TO_STRING(ok)
            | STATS c = COUNT(*) BY port, ok_str
            | RENAME port AS p
            | SORT p ASC
            | LIMIT 10
            """, DATASET_NAME, S3_RESOURCE, externalSchema());
        var renameLogical = logicalOptimizerWithLatestVersion.optimize(renameAnalyzed);
        assertPlanConsistent(renameLogical);
        assertThat(Expressions.names(singleAggregate(renameLogical).groupings()), contains("port", "ok_str"));

        var hoistPipeline = new LogicalPlanOptimizer(logicalOptimizerCtx) {
            @Override
            protected List<Batch<LogicalPlan>> batches() {
                return List.of(
                    new Batch<>(
                        "Operators",
                        Limiter.DEFAULT,
                        new PostponeInjectiveConversionAboveAggregate(),
                        new HoistProjects(),
                        new PushDownAndCombineOrderBy(),
                        new PushDownAndCombineLimits()
                    ),
                    new Batch<>("Cleanup", Limiter.ONCE, new ReplaceLimitAndSortAsTopN())
                );
            }
        };
        var hoistedRenameLogical = hoistPipeline.optimize(renameAnalyzed);
        assertPlanConsistent(hoistedRenameLogical);
        var hoistedRenameProject = as(hoistedRenameLogical, Project.class);
        var hoistedRenameTopN = as(hoistedRenameProject.child(), TopN.class);
        assertThat(Expressions.names(as(hoistedRenameTopN.child(), Aggregate.class).groupings()), contains("port", "ok_str"));
        assertPushedExternalTopN(hoistedRenameTopN, 1, 10);

        // 2. Full LogicalPlanOptimizer when Project is not folded into Aggregate (aliasing EVAL -> Project with
        // duplicate projection keeps Project between OrderBy and Aggregate until HoistProjects lifts it past SORT/LIMIT).
        var duplicateProjAnalyzed = analyzedDatasetPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport), ok_str = TO_STRING(ok)
            | STATS c = COUNT(*) BY port, ok_str
            | EVAL p = port
            | KEEP c, port, p, ok_str
            | SORT p ASC
            | LIMIT 10
            """, DATASET_NAME, S3_RESOURCE, externalSchema());
        var duplicateProjLogical = logicalOptimizerWithLatestVersion.optimize(duplicateProjAnalyzed);
        assertPlanConsistent(duplicateProjLogical);
        var duplicateProj = as(duplicateProjLogical, Project.class);
        var duplicateProjTopN = as(duplicateProj.child(), TopN.class);
        assertThat(Expressions.names(as(duplicateProjTopN.child(), Aggregate.class).groupings()), contains("port", "ok_str"));
        assertPushedExternalTopN(duplicateProjTopN, 1, 10);
    }

    private static void assertPushedExternalTopN(LogicalPlan plan, int expectedSortKeys, int expectedLimit) {
        PhysicalPlan localPhysical = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(
                PlannerSettings.DEFAULTS,
                new EsqlFlags(true),
                EsqlTestUtils.TEST_CFG,
                FoldContext.small(),
                EsqlTestUtils.TEST_SEARCH_STATS
            )
        ).localOptimize(LocalMapper.INSTANCE.map(plan));

        List<ExternalSourceExec> sources = new ArrayList<>();
        localPhysical.forEachDown(ExternalSourceExec.class, sources::add);
        assertThat(sources, hasSize(1));
        BlockHash.TopNDef pushedTopN = sources.getFirst().pushedTopN();
        assertNotNull("PushTopNIntoExternalSource must fire when hoistable Project wraps Aggregate", pushedTopN);
        assertThat(pushedTopN.sortKeys(), hasSize(expectedSortKeys));
        assertThat(pushedTopN.limit(), equalTo(expectedLimit));
    }

    public void testDistributedPlanEvaluatesToStringAboveFinalAggregate() {
        var analyzed = defaultAnalyzer().minimumTransportVersion(TransportVersion.current()).query("""
            FROM test
            | EVAL lang_str = TO_STRING(languages)
            | STATS c = COUNT(*) BY lang_str
            | SORT c DESC
            | LIMIT 5
            """);
        var logical = logicalOptimizerWithLatestVersion.optimize(analyzed);
        assertPlanConsistent(logical);

        var mapped = new Mapper().map(new Versioned<>(logical, TransportVersion.current()));
        var physical = new PhysicalPlanOptimizer(new PhysicalOptimizerContext(EsqlTestUtils.TEST_CFG, TransportVersion.current())).optimize(
            mapped
        );

        List<AggregateExec> finalAggs = new ArrayList<>();
        physical.forEachDown(AggregateExec.class, agg -> {
            if (agg.getMode() == AggregatorMode.FINAL) {
                finalAggs.add(agg);
            }
        });
        assertThat(finalAggs, hasSize(1));
        AggregateExec finalAgg = finalAggs.getFirst();
        assertThat(Expressions.names(finalAgg.groupings()), contains("languages"));
        assertThat(finalAgg.groupings().getFirst().dataType(), equalTo(INTEGER));

        List<EvalExec> evalsAboveFinal = new ArrayList<>();
        for (PhysicalPlan node = physical; node != null && node != finalAgg; node = node.children().isEmpty()
            ? null
            : node.children().getFirst()) {
            if (node instanceof EvalExec evalExec && evalExec.fields().stream().anyMatch(f -> f.child() instanceof ToString)) {
                evalsAboveFinal.add(evalExec);
            }
        }
        assertThat("expected TO_STRING EvalExec above FINAL AggregateExec", evalsAboveFinal, hasSize(1));

        List<ExchangeExec> exchanges = new ArrayList<>();
        finalAgg.forEachDown(ExchangeExec.class, exchanges::add);
        assertThat(exchanges, hasSize(1));
        assertThat(Expressions.names(exchanges.getFirst().output()), not(contains("lang_str")));

        PhysicalPlan dataNodePlan = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(physical, EsqlTestUtils.TEST_CFG).v2();
        LogicalPlan fragment = as(as(dataNodePlan, ExchangeSinkExec.class).child(), FragmentExec.class).fragment();
        LogicalPlan localizedFragment = new LocalLogicalPlanOptimizer(
            new LocalLogicalOptimizerContext(EsqlTestUtils.TEST_CFG, FoldContext.small(), EsqlTestUtils.TEST_SEARCH_STATS)
        ).localOptimize(fragment);
        PhysicalPlan localPhysical = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(
                PlannerSettings.DEFAULTS,
                new EsqlFlags(true),
                EsqlTestUtils.TEST_CFG,
                FoldContext.small(),
                EsqlTestUtils.TEST_SEARCH_STATS
            )
        ).localOptimize(LocalMapper.INSTANCE.map(localizedFragment));
        List<AggregateExec> initialAggs = new ArrayList<>();
        localPhysical.forEachDown(AggregateExec.class, initialAggs::add);
        assertThat(initialAggs, hasSize(1));
        assertThat(initialAggs.getFirst().getMode(), equalTo(AggregatorMode.INITIAL));
        assertThat(Expressions.names(initialAggs.getFirst().groupings()), contains("languages"));
        localPhysical.forEachDown(EvalExec.class, e -> {
            for (var field : e.fields()) {
                assertThat(field.child(), not(instanceOf(ToString.class)));
            }
        });
    }

    public void testImplicitLimitMultiKeyLongActivatesTopNPreFilter() {
        var analyzed = analyzedDatasetPlan("""
            FROM vpc_flow
            | STATS c = COUNT(*) BY host_kw, TO_STRING(user_id)
            """, DATASET_NAME, S3_RESOURCE, externalSchema());
        var optimized = logicalOptimizerWithLatestVersion.optimize(analyzed);
        var project = as(optimized, Project.class);
        var postEval = as(project.child(), Eval.class);
        var topN = as(postEval.child(), TopN.class);
        var agg = as(topN.child(), Aggregate.class);
        assertThat(Expressions.names(agg.groupings()), contains("host_kw", "user_id"));
        var preFilter = as(agg.child(), TopNPreFilter.class);
        assertThat(preFilter.key().name(), equalTo("user_id"));
    }

    public void testConvergesInSinglePassWithoutOscillation() {
        var analyzed = analyzedDatasetPlan("""
            FROM vpc_flow
            | EVAL port = TO_STRING(dstport)
            | STATS c = COUNT(*) BY port
            | SORT c DESC
            | LIMIT 10
            """, DATASET_NAME, S3_RESOURCE, externalSchema());
        var optimized = optimize(analyzed);
        var rule = new PostponeInjectiveConversionAboveAggregate();
        assertThat(rule.apply(optimized), equalTo(optimized));
        assertThat(optimize(optimized), equalTo(optimized));
    }

    private LogicalPlan externalPlan(String query) {
        return datasetPlan(query, DATASET_NAME, S3_RESOURCE, externalSchema());
    }

    private static List<Attribute> externalSchema() {
        return List.of(
            referenceAttribute("dstport", INTEGER),
            referenceAttribute("user_id", LONG),
            referenceAttribute("bytes_ul", UNSIGNED_LONG),
            referenceAttribute("ok", BOOLEAN),
            referenceAttribute("dbl", DOUBLE),
            referenceAttribute("host_kw", KEYWORD)
        );
    }

    private static Aggregate singleAggregate(LogicalPlan plan) {
        List<Aggregate> aggregates = new ArrayList<>();
        plan.forEachDown(Aggregate.class, aggregates::add);
        assertThat(aggregates, hasSize(1));
        return aggregates.getFirst();
    }

    private static void assertPlanConsistent(LogicalPlan plan) {
        Failures failures = new Failures();
        plan.forEachDown(p -> PlanConsistencyChecker.checkPlan(p, failures));
        assertFalse("expected consistent plan, got: " + failures, failures.hasFailures());
    }
}
