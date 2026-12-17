/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolution;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NestedPredicateFilter;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Contains;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.EndsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.externalResolutionFor;
import static org.hamcrest.Matchers.containsString;

/**
 * What a {@code WHERE NESTED_ANY(...)} over a dataset's list of structs leaves in the plan. The predicate runs in the reader
 * alone, so a plan that keeps it in a {@code FilterExec} would answer it nowhere: the recorded plans are the proof that it
 * leaves the filter and travels on the source instead.
 * <p>
 * The format's pushdown is stubbed, because the parquet plugin is not on this module's path. The stub takes a predicate whose
 * body is a conjunction of the LIKE family and nothing else, which is what {@code ParquetFilterPushdownSupport} answers
 * exactly today; {@code NestedQueryFilterTypeTests} pins that rule where it lives.
 */
public class NestedAnyOverDatasetGoldenTests extends GoldenTestCase {

    private static final String RESOURCE = "s3://bucket/dns.parquet";
    private static final EnumSet<Stage> STAGES = EnumSet.of(Stage.LOGICAL_OPTIMIZATION, Stage.LOCAL_PHYSICAL_OPTIMIZATION);

    public void testFullyPushedPredicateLeavesTheFilter() {
        goldenTest("FROM dns | WHERE NESTED_ANY(answers, STARTS_WITH(answers.name, \"alpha\")) | KEEP question").run();
    }

    public void testTwoConjunctsOnTheSameElementArePushedTogether() {
        goldenTest(
            "FROM dns | WHERE NESTED_ANY(answers, STARTS_WITH(answers.name, \"alpha\") AND ENDS_WITH(answers.type, \"NAME\"))"
                + " | KEEP question"
        ).run();
    }

    /** A conjunct the source only answers as a superset is refused: no {@code FilterExec} is left to narrow it. */
    public void testPredicateTheSourceCannotAnswerIsRefused() {
        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> goldenTest("FROM dns | WHERE NESTED_ANY(answers, answers.ttl < 60) | KEEP question").run()
        );

        assertThat(e.getMessage(), containsString("NESTED_ANY over [answers] cannot be pushed to the [parquet] source"));
    }

    private TestBuilder goldenTest(String query) {
        assumeTrue("Requires external data source FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        assumeTrue("Requires NESTED_ANY", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        return builder(query).stages(STAGES)
            .since("esql_nested_any")
            .datasetMetadata(datasetMetadata())
            .externalSourceResolution(resolution())
            .formatReaderRegistry(registry());
    }

    /** Registers {@code dns} as an external dataset so {@code FROM dns} is an external relation. */
    private static ProjectMetadata datasetMetadata() {
        DataSource dataSource = new DataSource("dns_ds", "test", null, Map.of());
        Dataset dns = new Dataset("dns", new DataSourceReference("dns_ds"), RESOURCE, null, Map.of());
        return ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("dns_ds", dataSource)))
            .datasets(Map.of("dns", dns))
            .build();
    }

    private static ExternalSourceResolution resolution() {
        return externalResolutionFor(
            datasetMetadata(),
            Map.of(RESOURCE, new ExternalSourceResolution.ResolvedSource(schema(), FileList.UNRESOLVED, Map.of()))
        );
    }

    /** One list of structs, {@code answers}, beside an ordinary column. */
    private static ExternalSourceMetadata schema() {
        DatasetField element = DatasetField.struct(
            "e",
            true,
            Map.of(
                "name",
                DatasetField.value("name", DataType.KEYWORD, true),
                "type",
                DatasetField.value("type", DataType.KEYWORD, true),
                "ttl",
                DatasetField.value("ttl", DataType.LONG, true)
            )
        );
        List<DatasetField> schema = List.of(datasetColumn("question", DataType.KEYWORD, true), DatasetField.list("answers", true, element));
        return new ExternalSourceMetadata() {
            @Override
            public String location() {
                return RESOURCE;
            }

            @Override
            public List<DatasetField> schema() {
                return schema;
            }

            @Override
            public String sourceType() {
                return "parquet";
            }
        };
    }

    private static FormatReaderRegistry registry() {
        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        FormatReader reader = new StubReader();
        registry.registerLazy("parquet", (settings, blockFactory) -> reader, null, null);
        return registry;
    }

    /**
     * Takes a {@code NESTED_ANY} whose body is a conjunction of the LIKE family, and leaves every other filter where it is.
     * It stands in for the parquet pushdown, which lives in a plugin this module cannot depend on.
     */
    private static FilterPushdownSupport support() {
        return filters -> {
            List<NestedPredicate> predicates = new ArrayList<>();
            List<Expression> remainder = new ArrayList<>();
            for (Expression filter : filters) {
                if (filter instanceof NestedPredicate predicate && likeFamilyBody(predicate)) {
                    predicates.add(predicate);
                } else {
                    remainder.add(filter);
                }
            }
            if (predicates.isEmpty()) {
                return FilterPushdownSupport.PushdownResult.none(filters);
            }
            return new FilterPushdownSupport.PushdownResult(new NestedFilter(predicates), List.of(), remainder);
        };
    }

    private static boolean likeFamilyBody(NestedPredicate predicate) {
        return Predicates.splitAnd(predicate.body())
            .stream()
            .allMatch(
                conjunct -> conjunct instanceof StartsWith
                    || conjunct instanceof EndsWith
                    || conjunct instanceof Contains
                    || conjunct instanceof WildcardLike
            );
    }

    /** The smallest pushed filter that carries a {@code NESTED_ANY}, so the rule's guard can count what the source took. */
    private record NestedFilter(List<NestedPredicate> predicates) implements NestedPredicateFilter {
        @Override
        public int nestedPredicateCount() {
            return predicates.size();
        }
    }

    /** The pair of answers the rule consults; everything else stays unimplemented so accidental use is loud. */
    private record StubReader() implements NoConfigFormatReader {

        @Override
        public FilterPushdownSupport filterPushdownSupport() {
            return support();
        }

        @Override
        public boolean appliesNestedPredicates() {
            return true;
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
