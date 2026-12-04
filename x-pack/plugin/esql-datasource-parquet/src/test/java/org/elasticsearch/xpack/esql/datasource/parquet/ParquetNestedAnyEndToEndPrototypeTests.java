/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.optimizer.ExternalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.mapper.LocalMapper;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.logicalOptimizerContext;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.rewriteDatasetsUnsecured;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;

/**
 * PROTOTYPE, THROWAWAY. The whole path of {@code NESTED_ANY} over a Parquet dataset, from the query text to the rows: the real
 * reader reports the file's schema and its list of structures, the analyzer binds the query, the optimizers push the predicate into
 * the {@link ExternalSourceExec}, and the same reader evaluates it while it reads. The DNS rows are the ones of the Parquet
 * representation proposal, plus edge rows. The collection is never returned.
 */
public class ParquetNestedAnyEndToEndPrototypeTests extends ESTestCase {
    private static final String PATH = "memory://dns.parquet";
    private static final String DATASET = "dns";

    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    @Before
    public void requireCapabilities() {
        assumeTrue("NESTED_ANY is snapshot-only", Build.current().isSnapshot());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
    }

    public void testTheReaderReportsTheListAsACollectionAndNotAsAColumn() throws IOException {
        byte[] file = ParquetNestedAnyReaderPrototypeTests.write(
            ParquetNestedAnyReaderPrototypeTests.rows().subList(0, 4),
            ParquetNestedAnyReaderPrototypeTests.QUESTIONS.subList(0, 4),
            1024
        );
        SourceMetadata metadata = new ParquetFormatReader(blockFactory).metadata(ParquetNestedAnyReaderPrototypeTests.storage(file));
        assertThat(Expressions.names(metadata.schema()), contains("question"));
        assertThat(metadata.nestedCollections().keySet(), contains("answers"));
        assertThat(
            metadata.nestedCollections().get("answers"),
            equalTo(Map.of("name", DataType.KEYWORD, "type", DataType.KEYWORD, "ttl", DataType.LONG, "data", DataType.KEYWORD))
        );
    }

    public void testDocExample() throws IOException {
        Run run = run("FROM dns | WHERE NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60) | KEEP question", docRows());
        assertThat(run.questions(), contains("www.example.com"));
        assertThat(run.sourceOutput(), contains("question"));
        assertThat(run.pushedFilter(), instanceOf(ParquetNestedFilter.class));
        assertThat("nothing is left to evaluate above the reader", run.filtersAboveSource(), equalTo(0));
    }

    public void testTheTwoConditionsBelongToTheSameAnswer() throws IOException {
        Run oneQuantifier = run(
            "FROM dns | WHERE NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60) | KEEP question",
            docRows()
        );
        assertThat(oneQuantifier.questions(), contains("www.example.com"));
        Run twoQuantifiers = run(
            "FROM dns | WHERE NESTED_ANY(answers, answers.type == \"CNAME\") AND NESTED_ANY(answers, answers.ttl < 60) | KEEP question",
            docRows()
        );
        assertThat(twoQuantifiers.questions(), contains("www.example.com", "cdn.example.com"));
    }

    public void testNegation() throws IOException {
        Run run = run(
            "FROM dns | WHERE NOT NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60) | KEEP question",
            docRows()
        );
        assertThat(run.questions(), contains("api.example.com", "nx.example.com", "cdn.example.com"));
    }

    public void testEdgeRowsAcrossRowGroups() throws IOException {
        Run run = run("FROM dns | WHERE NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60) | KEEP question", allRows());
        assertThat(run.questions(), contains("www.example.com", "mixed.example.com"));
    }

    public void testLimitCountsSurvivors() throws IOException {
        Run run = run("FROM dns | WHERE NESTED_ANY(answers, answers.ttl < 100) | KEEP question | LIMIT 2", allRows());
        assertThat(run.questions(), hasSize(2));
    }

    public void testTheCollectionIsNotAColumn() {
        Exception e = expectThrows(Exception.class, () -> run("FROM dns | KEEP answers", docRows()));
        assertThat(e.getMessage(), containsString("Unknown column [answers]"));
    }

    public void testUnsupportedPlacementsFailInAnalysis() {
        for (String query : List.of(
            "FROM dns | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit",
            "FROM dns | WHERE question == \"x\" OR NESTED_ANY(answers, answers.ttl < 60)",
            "FROM dns | NESTED_EXPAND answers"
        )) {
            Exception e = expectThrows(Exception.class, () -> run(query, docRows()));
            assertNotNull(query, e.getMessage());
        }
    }

    private record Run(List<String> questions, List<String> sourceOutput, Object pushedFilter, int filtersAboveSource) {}

    private static byte[] docRows() throws IOException {
        return ParquetNestedAnyReaderPrototypeTests.write(
            ParquetNestedAnyReaderPrototypeTests.rows().subList(0, 4),
            ParquetNestedAnyReaderPrototypeTests.QUESTIONS.subList(0, 4),
            1024
        );
    }

    private static byte[] allRows() throws IOException {
        return ParquetNestedAnyReaderPrototypeTests.write(
            ParquetNestedAnyReaderPrototypeTests.rows(),
            ParquetNestedAnyReaderPrototypeTests.QUESTIONS,
            3
        );
    }

    private Run run(String query, byte[] file) throws IOException {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(ParquetNestedAnyReaderPrototypeTests.storage(file));
        ProjectMetadata project = datasetProject();
        var testAnalyzer = analyzer().externalSourceUnresolved(project, PATH, metadata.schema(), metadata.nestedCollections())
            .minimumTransportVersion(NestedPredicate.VERSION);
        LogicalPlan rewritten = rewriteDatasetsUnsecured(
            TEST_PARSER.parseQuery(query),
            project,
            TestIndexNameExpressionResolver.newInstance(),
            false
        );
        LogicalPlan analyzed = testAnalyzer.buildAnalyzer().analyze(rewritten);
        LogicalPlan optimized = new LogicalPlanOptimizer(
            logicalOptimizerContext(EsqlTestUtils.TEST_CFG, FoldContext.small(), TransportVersion.current())
        ).optimize(analyzed);
        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        registry.registerLazy("parquet", (settings, factory) -> reader, null, null);
        PhysicalPlan local = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(
                PlannerSettings.DEFAULTS,
                new EsqlFlags(true),
                EsqlTestUtils.TEST_CFG,
                FoldContext.small(),
                EsqlTestUtils.TEST_SEARCH_STATS,
                new ExternalOptimizerContext(registry)
            )
        ).localOptimize(LocalMapper.INSTANCE.map(optimized));

        List<ExternalSourceExec> sources = new ArrayList<>();
        local.forEachDown(ExternalSourceExec.class, sources::add);
        assertThat(sources, hasSize(1));
        ExternalSourceExec source = sources.getFirst();
        int[] filters = { 0 };
        local.forEachDown(FilterExec.class, f -> filters[0]++);
        List<String> output = Expressions.names(source.output());
        List<String> questions = new ArrayList<>();
        int limit = source.pushedLimit();
        ParquetFormatReader reading = source.pushedFilter() == null ? reader : reader.withPushedFilter(source.pushedFilter());
        try (
            CloseableIterator<Page> iterator = reading.read(
                ParquetNestedAnyReaderPrototypeTests.storage(file),
                FormatReadContext.builder().projectedColumns(output).batchSize(2).rowLimit(limit).build()
            )
        ) {
            while (iterator.hasNext()) {
                Page page = iterator.next();
                try {
                    BytesRefBlock block = page.getBlock(0);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        questions.add(block.getBytesRef(block.getFirstValueIndex(p), new BytesRef()).utf8ToString());
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return new Run(questions, output, source.pushedFilter(), filters[0]);
    }

    private static ProjectMetadata datasetProject() {
        DataSource dataSource = new DataSource("ds_source", "test", null, Map.of());
        Dataset dataset = new Dataset(DATASET, new DataSourceReference("ds_source"), PATH, null, Map.of(), null);
        return ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("ds_source", dataSource)))
            .datasets(Map.of(DATASET, dataset))
            .build();
    }
}
