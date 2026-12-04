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
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.optimizer.ExternalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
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
        probe("or with plain column", "FROM dns | WHERE question == \"x\" OR NESTED_ANY(answers, answers.ttl < 60)", offered);
        probe("stats", "FROM dns | WHERE NESTED_ANY(answers, answers.ttl < 60) | STATS c = COUNT(*)", offered);
        System.out.println("\nOFFERED TO THE READER: " + offered);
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
                    new ExternalOptimizerContext(registry(offered))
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

    private static FormatReaderRegistry registry(List<Expression> offered) {
        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        StubReader parquet = new StubReader(offered);
        registry.registerLazy("parquet", (settings, blockFactory) -> parquet, null, null);
        return registry;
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

    /** Accepts a {@link NestedPredicate} conjunct, and the same under a {@code NOT}, as an exact push. Everything else stays. */
    private static class StubReader implements NoConfigFormatReader {
        private final List<Expression> offered;

        StubReader(List<Expression> offered) {
            this.offered = offered;
        }

        @Override
        public FilterPushdownSupport filterPushdownSupport() {
            return filters -> {
                offered.addAll(filters);
                List<Expression> pushed = filters.stream()
                    .filter(f -> f instanceof NestedPredicate || f instanceof Not not && not.field() instanceof NestedPredicate)
                    .toList();
                List<Expression> remainder = filters.stream().filter(f -> pushed.contains(f) == false).toList();
                return pushed.isEmpty()
                    ? FilterPushdownSupport.PushdownResult.none(filters)
                    : new FilterPushdownSupport.PushdownResult("stub-nested-filter", pushed, remainder);
            };
        }

        @Override
        public boolean dropsRowsUnderPushedFilter() {
            return true;
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String formatName() {
            return "parquet";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".parquet");
        }

        @Override
        public void close() {}
    }
}
