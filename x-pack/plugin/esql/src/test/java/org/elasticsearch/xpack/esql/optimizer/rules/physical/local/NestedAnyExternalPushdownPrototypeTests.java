/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.optimizer.ExternalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.NestedPredicateStubFormatReader;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.mapper.LocalMapper;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.logicalOptimizerContext;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.rewriteDatasetsUnsecured;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

/**
 * PROTOTYPE, THROWAWAY. Stage 2 of the top-down NESTED_ANY over Parquet prototype: analyzed plan, logical optimization,
 * {@link LocalMapper} and the local physical optimizer over a dataset whose reader accepts {@link NestedPredicate} conjuncts. The
 * reader is a stub, because the real one lives in a plugin this module cannot depend on. Prints every plan.
 */
public class NestedAnyExternalPushdownPrototypeTests extends ESTestCase {
    private static final String S3_PATH = "s3://bucket/dns.parquet";
    private static final String DATASET = "dns";

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testProbe() {
        assumeTrue("NESTED_ANY is snapshot-only", Build.current().isSnapshot());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        List<Expression> offered = new ArrayList<>();
        probe(
            "doc example",
            "FROM dns | WHERE NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60) | KEEP question",
            offered
        );
        probe("whole row", "FROM dns | WHERE NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60)", offered);
        probe("with other filter", "FROM dns | WHERE question LIKE \"www*\" AND NESTED_ANY(answers, answers.ttl < 60)", offered);
        probe("not", "FROM dns | WHERE NOT NESTED_ANY(answers, answers.ttl < 60)", offered);
        probe("eval form", "FROM dns | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit", offered);
        probe(
            "eval after where",
            "FROM dns | WHERE question LIKE \"www*\" | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit",
            offered
        );
        probe("eval not", "FROM dns | EVAL miss = NOT NESTED_ANY(answers, answers.ttl < 60) | KEEP question, miss", offered);
        probe(
            "eval then limit",
            "FROM dns | SORT question | LIMIT 5 | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit",
            offered
        );
        probe(
            "eval after limit only",
            "FROM dns | LIMIT 5 | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit",
            offered
        );
        probe(
            "eval mixed after sort and limit",
            "FROM dns | SORT question | LIMIT 5 | EVAL hit = NESTED_ANY(answers, answers.ttl < 60), len = LENGTH(question) "
                + "| KEEP question, hit, len",
            offered
        );
        probe(
            "eval after sort, limit and keep",
            "FROM dns | SORT question | LIMIT 5 | KEEP question | EVAL hit = NESTED_ANY(answers, answers.ttl < 60)",
            offered
        );
        probe("eval then stats", "FROM dns | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | STATS c = COUNT(*) BY hit", offered);
        probe(
            "eval and where",
            "FROM dns | WHERE NESTED_ANY(answers, answers.ttl < 60) "
                + "| EVAL hit = NESTED_ANY(answers, answers.type == \"A\") | KEEP question, hit",
            offered
        );
        probe(
            "eval nested expression",
            "FROM dns | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) AND question == \"x\" | KEEP hit",
            offered
        );
        probe("or with plain column", "FROM dns | WHERE question == \"x\" OR NESTED_ANY(answers, answers.ttl < 60)", offered);
        probe("stats", "FROM dns | WHERE NESTED_ANY(answers, answers.ttl < 60) | STATS c = COUNT(*)", offered);
        System.out.println("\nOFFERED TO THE READER: " + offered);
    }

    public void testOnlyTheNestedFieldIsHoistedBelowTheLimit() {
        assumeTrue("NESTED_ANY is snapshot-only", Build.current().isSnapshot());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        LogicalPlan optimized = optimize(
            "FROM dns | SORT question | LIMIT 5 | EVAL hit = NESTED_ANY(answers, answers.ttl < 60), len = LENGTH(question) "
                + "| KEEP question, hit, len"
        );
        List<Eval> evals = new ArrayList<>();
        optimized.forEachDown(Eval.class, evals::add);
        Eval nested = evals.stream().filter(e -> e.fields().stream().anyMatch(f -> f.child() instanceof NestedPredicate)).findFirst().get();
        Eval late = evals.stream().filter(e -> e.fields().stream().anyMatch(f -> f.name().equals("len"))).findFirst().get();
        assertThat(nested.fields().stream().map(Alias::name).toList(), equalTo(List.of("hit")));
        assertThat(nested.child(), instanceOf(ExternalRelation.class));
        assertThat(late.fields().stream().map(Alias::name).toList(), equalTo(List.of("len")));
        assertTrue("len must stay above the top n", late.anyMatch(p -> p instanceof TopN));
        assertThat(optimized.output().stream().map(Attribute::name).toList(), equalTo(List.of("question", "hit", "len")));
    }

    public void testHoistLeavesOtherShapesAlone() {
        assumeTrue("NESTED_ANY is snapshot-only", Build.current().isSnapshot());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        LogicalPlan plain = optimize("FROM dns | EVAL len = LENGTH(question) | SORT question | LIMIT 5 | KEEP question, len");
        plain.forEachDown(Eval.class, e -> assertThat(e.fields().stream().map(Alias::name).toList(), equalTo(List.of("len"))));
    }

    private static LogicalPlan optimize(String query) {
        return new LogicalPlanOptimizer(logicalOptimizerContext(EsqlTestUtils.TEST_CFG, FoldContext.small(), TransportVersion.current()))
            .optimize(analyze(query));
    }

    private static void probe(String label, String query, List<Expression> offered) {
        StringBuilder out = new StringBuilder("\nPROBE [").append(label).append("] ").append(query).append('\n');
        try {
            LogicalPlan analyzed = analyze(query);
            LogicalPlan optimized = new LogicalPlanOptimizer(
                logicalOptimizerContext(EsqlTestUtils.TEST_CFG, FoldContext.small(), TransportVersion.current())
            ).optimize(analyzed);
            out.append("  logical:\n").append(indent(optimized.toString()));
            PhysicalPlan mapped = LocalMapper.INSTANCE.map(optimized);
            PhysicalPlan local = new LocalPhysicalPlanOptimizer(
                new LocalPhysicalOptimizerContext(
                    PlannerSettings.DEFAULTS,
                    new EsqlFlags(true),
                    EsqlTestUtils.TEST_CFG,
                    FoldContext.small(),
                    EsqlTestUtils.TEST_SEARCH_STATS,
                    new ExternalOptimizerContext(NestedPredicateStubFormatReader.registry(offered))
                )
            ).localOptimize(mapped);
            out.append("  physical:\n").append(indent(local.toString()));
            local.forEachDown(ExternalSourceExec.class, e -> {
                out.append("  source output: ").append(Expressions.names(e.output())).append('\n');
                out.append("  pushedFilter: ").append(e.pushedFilter()).append('\n');
                out.append("  pushedExpressions: ").append(e.pushedExpressions()).append('\n');
            });
        } catch (Throwable t) {
            out.append("  outcome: THROWS ").append(t.getClass().getSimpleName()).append('\n');
            out.append("  message: ").append(String.valueOf(t.getMessage()).replace("\n", "\n           ")).append('\n');
        }
        System.out.println(out);
    }

    private static String indent(String s) {
        return "    " + s.replace("\n", "\n    ") + "\n";
    }

    private static LogicalPlan analyze(String query) {
        List<Attribute> schema = List.of(referenceAttribute("question", KEYWORD), referenceAttribute("ttl_cap", LONG));
        Map<String, Map<String, DataType>> nested = new LinkedHashMap<>();
        Map<String, DataType> answers = new LinkedHashMap<>();
        answers.put("name", KEYWORD);
        answers.put("type", KEYWORD);
        answers.put("ttl", LONG);
        answers.put("data", KEYWORD);
        nested.put("answers", answers);
        ProjectMetadata project = datasetProject();
        var testAnalyzer = analyzer().externalSourceUnresolved(project, S3_PATH, schema, nested)
            .minimumTransportVersion(NestedPredicate.VERSION);
        LogicalPlan rewritten = rewriteDatasetsUnsecured(
            TEST_PARSER.parseQuery(query),
            project,
            TestIndexNameExpressionResolver.newInstance(),
            false
        );
        return testAnalyzer.buildAnalyzer().analyze(rewritten);
    }

    private static ProjectMetadata datasetProject() {
        DataSource dataSource = new DataSource("ds_source", "test", null, Map.of());
        Dataset dataset = new Dataset(DATASET, new DataSourceReference("ds_source"), S3_PATH, null, Map.of(), null);
        return ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("ds_source", dataSource)))
            .datasets(Map.of(DATASET, dataset))
            .build();
    }
}
