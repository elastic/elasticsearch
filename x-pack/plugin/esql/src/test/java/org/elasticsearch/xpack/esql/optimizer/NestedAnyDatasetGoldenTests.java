/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.Build;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolution;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.externalResolutionFor;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;

/**
 * Golden (plan) tests for {@code NESTED_ANY} over a dataset: the logical hoist of the {@code EVAL} below a {@code LIMIT}, and the
 * physical rules that hand the predicate, as a filter or as a computed column, to the dataset's reader. The reader is a stub that
 * accepts every {@code NESTED_ANY}; the real one is covered by the Parquet plugin's tests, which also check the rows.
 */
public class NestedAnyDatasetGoldenTests extends GoldenTestCase {
    private static final String ESQL_NESTED_ANY = "esql_nested_any";
    private static final String RESOURCE = "s3://bucket/dns.parquet";

    @ParametersFactory(argumentFormatting = "%1$s")
    public static Iterable<Object[]> parameters() {
        return goldenModes();
    }

    public NestedAnyDatasetGoldenTests(@Name("mode") String mode) {
        super(mode);
    }

    private static final EnumSet<Stage> STAGES = EnumSet.of(
        Stage.LOGICAL_OPTIMIZATION,
        Stage.PHYSICAL_OPTIMIZATION,
        Stage.LOCAL_PHYSICAL_OPTIMIZATION
    );

    /** The filter form: the predicate is pushed to the reader, and the rows it drops never leave the source. */
    public void testWhere() {
        goldenTest("FROM dns | WHERE NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60) | KEEP question");
    }

    public void testWhereNot() {
        goldenTest("FROM dns | WHERE NOT NESTED_ANY(answers, answers.ttl < 60) | KEEP question");
    }

    /** The reader emits the boolean column, a projection hides it again, and the user's field refers to it. */
    public void testEval() {
        goldenTest("FROM dns | EVAL hit = NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60) | KEEP question, hit");
    }

    /** The reader's column sits under a {@code NOT}, which stays above the source. */
    public void testEvalNot() {
        goldenTest("FROM dns | EVAL miss = NOT NESTED_ANY(answers, answers.ttl < 60) | KEEP question, miss");
    }

    /** One reader filter carries both the filter and the computed column. */
    public void testWhereAndEval() {
        goldenTest(
            "FROM dns | WHERE NESTED_ANY(answers, answers.ttl < 60) | EVAL hit = NESTED_ANY(answers, answers.type == \"A\") "
                + "| KEEP question, hit"
        );
    }

    /** A flat filter stays above the source, so the reader's column stays aligned with its rows. */
    public void testEvalBesideAFlatFilter() {
        goldenTest(
            "FROM dns | WHERE question == \"www.example.com\" | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit"
        );
    }

    /** The {@code EVAL} moves below the sort, so the reader still produces the column. */
    public void testEvalAfterSort() {
        goldenTest("FROM dns | SORT question | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit");
    }

    /** The logical hoist: the {@code EVAL} moves below {@code SORT | LIMIT}, down to the source. */
    public void testEvalAfterSortAndLimit() {
        goldenTest("FROM dns | SORT question | LIMIT 5 | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit");
    }

    public void testEvalAfterLimitWithoutSort() {
        goldenTest("FROM dns | LIMIT 5 | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit");
    }

    /** Only the nested field moves below the {@code LIMIT}. {@code len} is still computed on the surviving rows. */
    public void testOnlyTheNestedFieldMovesBelowTheLimit() {
        goldenTest(
            "FROM dns | SORT question | LIMIT 5 | EVAL hit = NESTED_ANY(answers, answers.ttl < 60), len = LENGTH(question) "
                + "| KEEP question, hit, len"
        );
    }

    /** A field that reads the nested result stays above the {@code LIMIT} too. */
    public void testFieldReadingTheNestedResultStaysAboveTheLimit() {
        goldenTest(
            "FROM dns | SORT question | LIMIT 5 | EVAL hit = NESTED_ANY(answers, answers.ttl < 60), both = hit AND question == \"x\" "
                + "| KEEP question, hit, both"
        );
    }

    /** No {@code NESTED_ANY}: the rule leaves the plan alone. */
    public void testPlainEvalAfterLimitIsUntouched() {
        goldenTest("FROM dns | SORT question | LIMIT 5 | EVAL len = LENGTH(question) | KEEP question, len");
    }

    private void goldenTest(String query) {
        TestBuilder builder = builder(query);
        assumeTrue("NESTED_ANY is snapshot-only", Build.current().isSnapshot());
        assumeTrue("Requires external data source FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        builder.stages(STAGES)
            .since(ESQL_NESTED_ANY)
            .datasetMetadata(datasetMetadata())
            .externalSourceResolution(externalSourceResolution())
            .formatReaderRegistry(NestedPredicateStubFormatReader.registry(new ArrayList<Expression>()))
            .run();
    }

    private static ProjectMetadata datasetMetadata() {
        DataSource dataSource = new DataSource("dns_ds", "test", null, Map.of());
        Dataset dataset = new Dataset("dns", new DataSourceReference("dns_ds"), RESOURCE, null, Map.of());
        return ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("dns_ds", dataSource)))
            .datasets(Map.of("dns", dataset))
            .build();
    }

    private static ExternalSourceResolution externalSourceResolution() {
        return externalResolutionFor(
            datasetMetadata(),
            Map.of(RESOURCE, new ExternalSourceResolution.ResolvedSource(dnsSchema(), FileList.UNRESOLVED, Map.of()))
        );
    }

    /** A {@code question} column and an {@code answers} list of structs, which a query reads only through {@code NESTED_ANY}. */
    private static ExternalSourceMetadata dnsSchema() {
        List<Attribute> schema = List.of(referenceAttribute("question", DataType.KEYWORD), referenceAttribute("ttl_cap", DataType.LONG));
        Map<String, DataType> answers = new LinkedHashMap<>();
        answers.put("name", DataType.KEYWORD);
        answers.put("type", DataType.KEYWORD);
        answers.put("ttl", DataType.LONG);
        answers.put("data", DataType.KEYWORD);
        Map<String, Object> stamp = Map.of(
            SourceMetadata.NESTED_COLLECTIONS_KEY,
            SourceMetadata.stampNestedCollections(Map.of("answers", answers))
        );
        return new ExternalSourceMetadata() {
            @Override
            public String location() {
                return RESOURCE;
            }

            @Override
            public List<Attribute> schema() {
                return schema;
            }

            @Override
            public String sourceType() {
                return "parquet";
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return stamp;
            }
        };
    }
}
