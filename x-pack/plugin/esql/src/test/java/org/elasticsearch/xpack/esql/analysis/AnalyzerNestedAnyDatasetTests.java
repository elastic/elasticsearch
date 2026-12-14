/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedAny;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.hamcrest.Matcher;
import org.junit.Before;

import java.util.ArrayList;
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
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.startsWith;

/**
 * Analysis of {@code NESTED_ANY} over a dataset whose source holds the collection {@code answers} of structures, declared through
 * {@code SourceMetadata#nestedSchemas}. {@link #bind} stops before the verifier, which refuses the bound predicate.
 */
public class AnalyzerNestedAnyDatasetTests extends ESTestCase {
    private static final String S3_PATH = "s3://bucket/dns.parquet";
    private static final String DATASET = "dns";

    @Before
    public void requireCapabilities() {
        assumeTrue("NESTED_ANY is snapshot-only", Build.current().isSnapshot());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testNestedScopeIsNotAnOutputColumn() {
        LogicalPlan plan = analyze("FROM dns");
        assertThat(names(plan.output()), contains("question", "ttl_cap"));
        assertThat(nestedScopeNames(plan), empty());
    }

    public void testNestedScopeIsHiddenBehindDropAndRename() {
        LogicalPlan plan = analyze("FROM dns | RENAME question AS q | DROP ttl_cap");
        assertThat(names(plan.output()), contains("q"));
        assertThat(nestedScopeNames(plan), empty());
    }

    public void testWhereBindsToANestedPredicate() {
        LogicalPlan plan = bind("FROM dns | WHERE NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60) | KEEP question");
        NestedPredicate predicate = predicate(plan);
        assertThat(predicate.path(), equalTo("answers"));
        assertThat(predicate.dataType(), equalTo(DataType.BOOLEAN));
        assertThat(anyNestedAny(plan), equalTo(false));
        assertThat(names(plan.output()), contains("question"));
        assertThat(nestedScopeNames(plan), empty());
    }

    public void testOneArgumentFormBindsToTheSamePath() {
        LogicalPlan plan = bind("FROM dns | WHERE NESTED_ANY(answers.ttl < 60)");
        assertThat(predicate(plan).path(), equalTo("answers"));
        assertThat(names(plan.output()), contains("question", "ttl_cap"));
    }

    public void testEvalBindsToABooleanColumn() {
        LogicalPlan plan = bind("FROM dns | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit");
        assertThat(names(plan.output()), contains("question", "hit"));
        assertThat(plan.output().getLast().dataType(), equalTo(DataType.BOOLEAN));
        assertThat(predicate(plan).path(), equalTo("answers"));
        assertThat(nestedScopeNames(plan), empty());
    }

    public void testNegatedPredicateBinds() {
        assertThat(predicate(bind("FROM dns | WHERE NOT NESTED_ANY(answers, answers.ttl < 60)")).path(), equalTo("answers"));
        assertThat(predicate(bind("FROM dns | EVAL miss = NOT NESTED_ANY(answers, answers.ttl < 60)")).path(), equalTo("answers"));
    }

    public void testBodyCannotReadAnOuterColumn() {
        error(
            "FROM dns | EVAL cap = ttl_cap * 2 | WHERE NESTED_ANY(answers, answers.ttl < cap)",
            containsString("Field [cap] is outside the nested scope")
        );
    }

    public void testUnknownChildIsOutsideTheNestedScope() {
        error("FROM dns | WHERE NESTED_ANY(answers, answers.nope == 1)", startsWith("Found 1 problem"));
    }

    public void testExpandIsRefused() {
        error(
            "FROM dns | NESTED_EXPAND answers | KEEP question, answers.type",
            containsString("NESTED_EXPAND is not supported over a dataset")
        );
    }

    public void testColumnNamedLikeTheCollectionReplacesIt() {
        List<Attribute> schema = List.of(referenceAttribute("question", KEYWORD), referenceAttribute("answers", DataType.UNSUPPORTED));
        TestAnalyzer analyzer = datasetAnalyzer(NestedPredicate.VERSION, schema);
        assertThat(predicate(bind(analyzer, "FROM dns | WHERE NESTED_ANY(answers.ttl < 60)")).path(), equalTo("answers"));
        error(
            analyzer,
            "FROM dns | WHERE NESTED_ANY(answers, answers.ttl < 60)",
            containsString("NESTED_ANY cannot use [answers]: a column of that name replaces it here")
        );
    }

    static TestAnalyzer datasetAnalyzer(TransportVersion minimumVersion) {
        return datasetAnalyzer(minimumVersion, List.of(referenceAttribute("question", KEYWORD), referenceAttribute("ttl_cap", LONG)));
    }

    static TestAnalyzer datasetAnalyzer(TransportVersion minimumVersion, List<Attribute> schema) {
        Map<String, DataType> answers = new LinkedHashMap<>();
        answers.put("name", KEYWORD);
        answers.put("type", KEYWORD);
        answers.put("ttl", LONG);
        answers.put("data", KEYWORD);
        return analyzer().externalSourceUnresolved(datasetProject(), S3_PATH, schema, Map.of("answers", answers))
            .minimumTransportVersion(minimumVersion);
    }

    static LogicalPlan analyze(TestAnalyzer analyzer, String query) {
        return analyzer.buildAnalyzer().analyze(rewrite(query));
    }

    static String error(TestAnalyzer analyzer, String query, Matcher<String> messageMatcher) {
        VerificationException e = expectThrows(VerificationException.class, () -> analyze(analyzer, query));
        assertThat(e.getMessage(), messageMatcher);
        return e.getMessage();
    }

    static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    private LogicalPlan analyze(String query) {
        return analyze(datasetAnalyzer(NestedPredicate.VERSION), query);
    }

    private String error(String query, Matcher<String> messageMatcher) {
        return error(datasetAnalyzer(NestedPredicate.VERSION), query, messageMatcher);
    }

    private LogicalPlan bind(String query) {
        return bind(datasetAnalyzer(NestedPredicate.VERSION), query);
    }

    private static LogicalPlan bind(TestAnalyzer testAnalyzer, String query) {
        return new UnverifiedAnalyzer(testAnalyzer.buildContext()).bind(rewrite(query));
    }

    private static class UnverifiedAnalyzer extends Analyzer {
        UnverifiedAnalyzer(AnalyzerContext context) {
            super(context, EsqlTestUtils.TEST_VERIFIER);
        }

        LogicalPlan bind(LogicalPlan plan) {
            return execute(plan);
        }
    }

    private static LogicalPlan rewrite(String query) {
        return rewriteDatasetsUnsecured(
            TEST_PARSER.parseQuery(query),
            datasetProject(),
            TestIndexNameExpressionResolver.newInstance(),
            false
        );
    }

    private static ProjectMetadata datasetProject() {
        DataSource dataSource = new DataSource("ds_source", "test", null, Map.of());
        Dataset dataset = new Dataset(DATASET, new DataSourceReference("ds_source"), S3_PATH, null, Map.of(), null);
        return ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("ds_source", dataSource)))
            .datasets(Map.of(DATASET, dataset))
            .build();
    }

    private static NestedPredicate predicate(LogicalPlan plan) {
        List<NestedPredicate> found = new ArrayList<>();
        plan.forEachExpressionDown(NestedPredicate.class, found::add);
        assertThat(found, hasSize(1));
        return found.getFirst();
    }

    private static boolean anyNestedAny(LogicalPlan plan) {
        List<NestedAny> found = new ArrayList<>();
        plan.forEachExpressionDown(NestedAny.class, found::add);
        return found.isEmpty() == false;
    }

    private static List<String> nestedScopeNames(LogicalPlan plan) {
        List<String> found = new ArrayList<>();
        plan.forEachDown(node -> {
            for (Attribute attribute : node.output()) {
                if (attribute.name().startsWith(NestedScopeField.PREFIX)) {
                    found.add(attribute.name());
                }
            }
        });
        return found;
    }
}
