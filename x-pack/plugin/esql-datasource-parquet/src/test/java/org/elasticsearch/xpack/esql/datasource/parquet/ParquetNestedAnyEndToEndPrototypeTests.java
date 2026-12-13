/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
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

import java.io.ByteArrayOutputStream;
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
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.startsWith;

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
        assertThat(metadata.schema().stream().map(DatasetField::name).toList(), contains("question"));
        assertThat(metadata.nestedSchemas().keySet(), contains("answers"));
        assertThat(
            metadata.nestedSchemas().get("answers"),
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

    public void testEvalEmitsABooleanColumnAndDropsNoRows() throws IOException {
        Run run = run(
            "FROM dns | EVAL hit = NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60) | KEEP question, hit",
            docRows()
        );
        assertThat(run.questions(), contains("www.example.com", "api.example.com", "nx.example.com", "cdn.example.com"));
        assertThat(run.column(), contains(true, false, false, false));
        assertThat(run.sourceOutput().getFirst(), equalTo("question"));
        assertThat(run.sourceOutput().get(1), startsWith("$$nested_any$"));
        assertThat(run.pushedFilter(), instanceOf(ParquetNestedFilter.class));
        assertThat(run.filtersAboveSource(), equalTo(0));
    }

    public void testEvalColumnAgreesWithWhereAcrossRowGroups() throws IOException {
        String predicate = "NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60)";
        List<String> kept = run("FROM dns | WHERE " + predicate + " | KEEP question", allRows()).questions();
        Run eval = run("FROM dns | EVAL hit = " + predicate + " | KEEP question, hit", allRows());
        assertThat(eval.questions(), hasSize(ParquetNestedAnyReaderPrototypeTests.rows().size()));
        List<String> flagged = new ArrayList<>();
        for (int i = 0; i < eval.questions().size(); i++) {
            if (eval.column().get(i)) {
                flagged.add(eval.questions().get(i));
            }
        }
        assertThat(flagged, equalTo(kept));
    }

    public void testEvalAfterWhereKeepsTheColumnAlignedWithTheSurvivors() throws IOException {
        String narrow = "NESTED_ANY(answers, answers.ttl < 100)";
        String wide = "NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60)";
        List<String> survivors = run("FROM dns | WHERE " + narrow + " | KEEP question", allRows()).questions();
        List<String> flagged = run("FROM dns | WHERE " + wide + " | KEEP question", allRows()).questions();
        Run run = run("FROM dns | WHERE " + narrow + " | EVAL hit = " + wide + " | KEEP question, hit", allRows());
        assertThat(run.questions(), equalTo(survivors));
        for (int i = 0; i < run.questions().size(); i++) {
            assertThat(run.questions().get(i), run.column().get(i), equalTo(flagged.contains(run.questions().get(i))));
        }
    }

    public void testEvalBesideAFlatFilterLeavesTheFlatFilterAboveTheSource() throws IOException {
        Run run = run(
            "FROM dns | WHERE question == \"www.example.com\" | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit",
            docRows()
        );
        assertThat(run.pushedFilter(), instanceOf(ParquetNestedFilter.class));
        assertThat(run.filtersAboveSource(), equalTo(1));
        assertThat(run.questions(), contains("www.example.com", "api.example.com", "nx.example.com", "cdn.example.com"));
    }

    public void testEvalAloneProjectsOnlyTheComputedColumn() throws IOException {
        Run run = run(
            "FROM dns | EVAL hit = NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60) | STATS c = COUNT(*) BY hit",
            docRows()
        );
        assertThat(run.sourceOutput(), hasSize(1));
        assertThat(run.column(), contains(true, false, false, false));
    }

    public void testEvalAfterASortAndLimitIsHoistedToTheReader() throws IOException {
        Run run = run(
            "FROM dns | SORT question | LIMIT 2 | EVAL hit = NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60) "
                + "| KEEP question, hit",
            docRows()
        );
        assertThat(run.sourceOutput().getFirst(), equalTo("question"));
        assertThat(run.sourceOutput().get(1), startsWith("$$nested_any$"));
        assertThat(run.pushedFilter(), instanceOf(ParquetNestedFilter.class));
        assertThat(run.column(), contains(true, false, false, false));
    }

    public void testEvalAfterALimitWithoutSortIsHoistedToTheReader() throws IOException {
        Run run = run(
            "FROM dns | LIMIT 3 | EVAL hit = NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60) | KEEP question, hit",
            docRows()
        );
        assertThat(run.sourceOutput().get(1), startsWith("$$nested_any$"));
        assertThat(run.column(), contains(true, false, false, false));
    }

    public void testOnlyTheNestedFieldMovesBelowTheLimit() throws IOException {
        Run run = run(
            "FROM dns | SORT question | LIMIT 2 "
                + "| EVAL hit = NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60), len = LENGTH(question) "
                + "| KEEP question, hit, len",
            docRows()
        );
        assertThat(run.sourceOutput(), hasSize(2));
        assertThat(run.sourceOutput().get(1), startsWith("$$nested_any$"));
        assertThat(run.column(), contains(true, false, false, false));
    }

    public void testUnsupportedPlacementsFailInAnalysis() {
        for (String query : List.of(
            "FROM dns | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) AND question == \"x\" | KEEP question, hit",
            "FROM dns | WHERE question == \"x\" OR NESTED_ANY(answers, answers.ttl < 60)",
            "FROM dns | NESTED_EXPAND answers"
        )) {
            Exception e = expectThrows(Exception.class, () -> run(query, docRows()));
            assertNotNull(query, e.getMessage());
        }
    }

    public void testTheReaderReportsEveryListOfStructsAsItsOwnCollection() throws IOException {
        byte[] file = twoCollections(1024);
        SourceMetadata metadata = new ParquetFormatReader(blockFactory).metadata(ParquetNestedAnyReaderPrototypeTests.storage(file));
        assertThat(metadata.schema().stream().map(DatasetField::name).toList(), contains("question"));
        assertThat(metadata.nestedSchemas().keySet(), containsInAnyOrder("answers", "tags"));
        assertThat(metadata.nestedSchemas().get("answers"), equalTo(Map.of("type", DataType.KEYWORD, "ttl", DataType.LONG)));
        assertThat(metadata.nestedSchemas().get("tags"), equalTo(Map.of("key", DataType.KEYWORD, "value", DataType.KEYWORD)));
    }

    public void testWhereOnEachCollection() throws IOException {
        assertThat(run("FROM dns | WHERE " + SHORT_CNAME + " | KEEP question", twoCollections(1024)).questions(), contains("www"));
        assertThat(run("FROM dns | WHERE " + PROD_ENV + " | KEEP question", twoCollections(1024)).questions(), contains("www", "nx"));
    }

    public void testWhereOnBothCollectionsInOneReaderFilter() throws IOException {
        Run run = run("FROM dns | WHERE " + SHORT_CNAME + " AND " + PROD_ENV + " | KEEP question", twoCollections(2));
        assertThat(run.questions(), contains("www"));
        assertThat(run.pushedFilter(), instanceOf(ParquetNestedFilter.class));
        assertThat(run.filtersAboveSource(), equalTo(0));
    }

    public void testNegatedWhereOnTheCollectionAFileRowLacks() throws IOException {
        Run run = run("FROM dns | WHERE NOT " + PROD_ENV + " | KEEP question", twoCollections(2));
        assertThat(run.questions(), contains("api", "cdn", "mix"));
    }

    public void testEvalColumnForEachCollection() throws IOException {
        Run run = run("FROM dns | EVAL a = " + SHORT_CNAME + ", t = " + PROD_ENV + " | KEEP question, a, t", twoCollections(2));
        assertThat(run.questions(), contains("www", "api", "nx", "cdn", "mix"));
        assertThat(run.columns(), contains(List.of(true, false, false, false, false), List.of(true, false, true, false, false)));
    }

    public void testWhereOnOneCollectionAndEvalOnTheOther() throws IOException {
        Run run = run("FROM dns | WHERE " + PROD_ENV + " | EVAL hit = " + SHORT_CNAME + " | KEEP question, hit", twoCollections(2));
        assertThat(run.questions(), contains("www", "nx"));
        assertThat(run.columns(), contains(List.of(true, false)));
    }

    public void testEvalOnBothCollectionsAfterASortAndLimit() throws IOException {
        Run run = run(
            "FROM dns | SORT question | LIMIT 3 | EVAL a = " + SHORT_CNAME + ", t = " + PROD_ENV + " | KEEP question, a, t",
            twoCollections(2)
        );
        assertThat(run.sourceOutput().stream().filter(name -> name.startsWith("$$nested_any$")).count(), equalTo(2L));
        assertThat(run.columns(), contains(List.of(true, false, false, false, false), List.of(true, false, true, false, false)));
    }

    private record Answer(String type, long ttl) {}

    private record Tag(String key, String value) {}

    private static final String SHORT_CNAME = "NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60)";
    private static final String PROD_ENV = "NESTED_ANY(tags, tags.key == \"env\" AND tags.value == \"prod\")";

    private static final String TWO_COLLECTIONS_SCHEMA = """
        message dns {
          required binary question (STRING);
          optional group answers (LIST) {
            repeated group list {
              optional group element {
                optional binary type (STRING);
                optional int64 ttl;
              }
            }
          }
          optional group tags (LIST) {
            repeated group list {
              optional group element {
                optional binary key (STRING);
                optional binary value (STRING);
              }
            }
          }
        }
        """;

    /** Five rows with two lists of structs: a CNAME with a short TTL and the prod tag, a row without tags, an empty list and so on. */
    private static byte[] twoCollections(int rowGroupRows) throws IOException {
        List<String> questions = List.of("www", "api", "nx", "cdn", "mix");
        List<List<Answer>> answers = List.of(
            List.of(new Answer("CNAME", 30L)),
            List.of(new Answer("A", 300L)),
            List.of(),
            List.of(new Answer("CNAME", 300L)),
            List.of(new Answer("A", 10L))
        );
        List<List<Tag>> tags = new ArrayList<>();
        tags.add(List.of(new Tag("env", "prod"), new Tag("tier", "web")));
        tags.add(List.of(new Tag("env", "dev")));
        tags.add(List.of(new Tag("env", "prod")));
        tags.add(null);
        tags.add(List.of(new Tag("tier", "db")));

        MessageType schema = MessageTypeParser.parseMessageType(TWO_COLLECTIONS_SCHEMA);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(ParquetNestedAnyReaderPrototypeTests.outputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withRowGroupRowCountLimit(rowGroupRows)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int r = 0; r < questions.size(); r++) {
                Group group = factory.newGroup();
                group.add("question", questions.get(r));
                Group answerList = group.addGroup("answers");
                for (Answer answer : answers.get(r)) {
                    Group element = answerList.addGroup("list").addGroup("element");
                    element.append("type", answer.type());
                    element.append("ttl", answer.ttl());
                }
                if (tags.get(r) != null) {
                    Group tagList = group.addGroup("tags");
                    for (Tag tag : tags.get(r)) {
                        Group element = tagList.addGroup("list").addGroup("element");
                        element.append("key", tag.key());
                        element.append("value", tag.value());
                    }
                }
                writer.write(group);
            }
        }
        return out.toByteArray();
    }

    private record Run(
        List<String> questions,
        List<String> sourceOutput,
        Object pushedFilter,
        int filtersAboveSource,
        List<Boolean> column,
        List<List<Boolean>> columns
    ) {}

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
        var testAnalyzer = analyzer().externalSourceUnresolved(
            project,
            PATH,
            Analyzer.datasetFieldsAsAttributes(Source.EMPTY, metadata.schema()),
            metadata.nestedSchemas()
        ).minimumTransportVersion(NestedPredicate.VERSION);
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
        List<Boolean> column = new ArrayList<>();
        int questionIndex = output.indexOf("question");
        int columnIndex = -1;
        List<Integer> columnIndexes = new ArrayList<>();
        List<List<Boolean>> columns = new ArrayList<>();
        for (int i = 0; i < output.size(); i++) {
            if (output.get(i).startsWith("$$nested_any$")) {
                columnIndex = i;
                columnIndexes.add(i);
                columns.add(new ArrayList<>());
            }
        }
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
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        if (questionIndex >= 0) {
                            BytesRefBlock block = page.getBlock(questionIndex);
                            questions.add(block.getBytesRef(block.getFirstValueIndex(p), new BytesRef()).utf8ToString());
                        }
                        if (columnIndex >= 0) {
                            BooleanBlock block = page.getBlock(columnIndex);
                            column.add(block.getBoolean(block.getFirstValueIndex(p)));
                        }
                        for (int c = 0; c < columnIndexes.size(); c++) {
                            BooleanBlock block = page.getBlock(columnIndexes.get(c));
                            columns.get(c).add(block.getBoolean(block.getFirstValueIndex(p)));
                        }
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return new Run(questions, output, source.pushedFilter(), filters[0], column, columns);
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
