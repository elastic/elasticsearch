/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.Build;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.rewriteDatasetsUnsecured;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;

/**
 * PROTOTYPE, THROWAWAY. Stage 1 of the top-down NESTED_ANY over Parquet prototype: does a query with {@code NESTED_ANY} over a
 * dataset whose source holds a collection of structures analyze, lower to a {@link NestedPredicate}, and keep the collection out of
 * the output? The source declares {@code dns.answers} through {@code SourceMetadata#nestedCollections}.
 */
public class NestedAnyExternalPrototypeTests extends ESTestCase {
    private static final String S3_PATH = "s3://bucket/dns.parquet";
    private static final String DATASET = "dns";

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testProbe() {
        assumeTrue("NESTED_ANY is snapshot-only", Build.current().isSnapshot());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());

        probe("control", "FROM dns | KEEP question");
        probe("doc example", "FROM dns | WHERE NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60) | KEEP question");
        probe("whole row", "FROM dns | WHERE NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60)");
        probe("one-argument form", "FROM dns | WHERE NESTED_ANY(answers.ttl < 60)");
        probe("or and not", "FROM dns | WHERE NESTED_ANY(answers, answers.type == \"A\" OR NOT answers.ttl > 60)");
        probe("eval form", "FROM dns | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit");
        probe("not", "FROM dns | WHERE NOT NESTED_ANY(answers, answers.ttl < 60)");
        probe("or with plain column", "FROM dns | WHERE question == \"x\" OR NESTED_ANY(answers, answers.ttl < 60)");
        probe("and with plain column", "FROM dns | WHERE question == \"x\" AND NESTED_ANY(answers, answers.ttl < 60)");
        probe("keep the collection", "FROM dns | KEEP answers");
        probe("read the collection", "FROM dns | EVAL x = answers");
        probe("outer reference", "FROM dns | EVAL limit = ttl_cap * 2 | WHERE NESTED_ANY(answers, answers.ttl < limit)");
        probe("unknown leaf", "FROM dns | WHERE NESTED_ANY(answers, answers.nope == 1)");
        probe("expand", "FROM dns | NESTED_EXPAND answers | KEEP question, answers.type");
    }

    private static void probe(String label, String query) {
        StringBuilder out = new StringBuilder("\nPROBE [").append(label).append("] ").append(query).append('\n');
        try {
            LogicalPlan plan = analyze(query);
            out.append("  outcome: ANALYZED\n");
            out.append("  output: ").append(Expressions.names(plan.output())).append('\n');
            out.append("  has NestedPredicate: ")
                .append(plan.anyMatch(p -> p.expressions().stream().anyMatch(e -> e.anyMatch(NestedPredicate.class::isInstance))))
                .append('\n');
            plan.forEachDown(Filter.class, f -> out.append("  filter: ").append(f.condition()).append('\n'));
            out.append("  plan:\n").append(indent(plan.toString()));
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
        Map<String, Map<String, org.elasticsearch.xpack.esql.core.type.DataType>> nested = new LinkedHashMap<>();
        Map<String, org.elasticsearch.xpack.esql.core.type.DataType> answers = new LinkedHashMap<>();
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
