/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.into.IntoOptions;
import org.elasticsearch.xpack.esql.parser.EsqlConfig;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.join.StubRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.junit.Before;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class IntoAnalysisTests extends AnalyzerTestCase {
    private static final String UNBOUNDED_SORT_PREFIX = "INTO cannot be preceded by an unbounded SORT [SORT language_name]";

    public IntoAnalysisTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requiresIntoCommand() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
    }

    public void testNoImplicitLimitAdded() {
        for (String query : List.of(
            "ROW a = 1 | INTO dst",
            "ROW a = 1 | FORK (WHERE true) (WHERE false) | INTO dst",
            "FROM employees | KEEP emp_no | INTO dst",
            "FROM employees | FORK (WHERE emp_no < 10010) (WHERE emp_no > 10090) | INTO dst",
            "FROM employees | FORK (STATS c = COUNT(*)) (WHERE emp_no < 10010) | INTO dst",
            "FROM employees, (FROM employees | WHERE emp_no < 10010) | INTO dst"
        )) {
            Into into = intoOfEmployees(query);
            assertThat(into.collectFirstChildren(Limit.class::isInstance), empty());
        }
    }

    public void testDescribeAfterIntoIsRejected() {
        analyzer().error("ROW a = 1 | INTO dst | DESCRIBE", containsString("INTO must be the last command of the query"));
    }

    public void testSyntheticAttributesStrippedFromChildOutput() {
        LogicalPlan plan = analyzer().query("ROW a = 1 | WHERE a IN (ROW b = 1) OR a > 0 | INTO dst");
        Into into = as(plan, Into.class);
        long syntheticCount = into.child()
            .output()
            .stream()
            .filter(attr -> attr.name().startsWith(Attribute.SYNTHETIC_ATTRIBUTE_NAME_PREFIX))
            .count();
        assertThat(syntheticCount, equalTo(0L));
    }

    public void testMustBeTheLastTopLevelCommand() {
        String error = "INTO must be the last command of the query";
        analyzer().stripErrorPrefix(true).error("ROW a = 1 | INTO dst | LIMIT 1", equalTo("1:13: " + error));
        analyzer().error("ROW a = 1 | FORK (INTO dst) (LIMIT 1)", containsString(error));
        analyzer().error("ROW a = 1 | FORK (INTO dst WITH {\"keep_going\": true}) (LIMIT 1)", containsString(error));
    }

    public void testRemoteIndexIsAnEligibleSource() {
        as(analyzer().addIndex("remote:employees", "mapping-default.json").query("FROM remote:employees | INTO dst"), Into.class);
        as(
            analyzer().addIndex("remote:employees", "mapping-default.json").query("FROM remote:employees | DESCRIBE | INTO dst"),
            Into.class
        );
    }

    public void testSortWithLimitIsAnEligibleSource() {
        Into into = intoOfEmployees("FROM employees | SORT emp_no | LIMIT 10 | INTO dst");
        Limit limit = as(into.child(), Limit.class);
        as(limit.child(), OrderBy.class);
        assertThat(into.collect(Limit.class), hasSize(1));
    }

    public void testUnboundedSortBeforeIntoIsRejected() {
        String error = "INTO cannot be preceded by an unbounded SORT [SORT emp_no]";
        analyzer().addEmployees().error("FROM employees | SORT emp_no | INTO dst", containsString(error));
        analyzer().addEmployees().error("FROM employees | SORT emp_no | KEEP emp_no | INTO dst", containsString(error));
        analyzer().addEmployees().error("FROM employees | SORT emp_no | LIMIT 5 | SORT emp_no | INTO dst", containsString(error));
        analyzer().error("ROW a = 1 | SORT a | INTO dst", containsString("INTO cannot be preceded by an unbounded SORT [SORT a]"));
        analyzer().addEmployees().error("FROM employees | FORK (SORT emp_no) (WHERE true) | INTO dst", containsString(error));
        analyzer().addEmployees().error("FROM employees | FORK (WHERE true) (SORT emp_no | KEEP emp_no) | INTO dst", containsString(error));
        analyzer().addEmployees().error("FROM employees, (FROM employees | SORT emp_no) | INTO dst", containsString(error));
    }

    public void testSortInsideABoundedBranchIsAnEligibleSource() {
        intoOfEmployees("FROM employees | FORK (SORT emp_no | LIMIT 5) (WHERE true) | INTO dst");
        intoOfEmployees("FROM employees, (FROM employees | SORT emp_no | LIMIT 5) | INTO dst");
    }

    /** The join reads its subquery into a hash table, so a SORT there is redundant and {@code PruneRedundantOrderBy} drops it. */
    public void testSortInAJoinSubqueryIsAnEligibleSource() {
        assumeTrue("LEFT OUTER JOIN requires snapshot builds", new EsqlConfig(TEST_FUNCTION_REGISTRY).isDevVersion());
        String join = """
            FROM employees
            | EVAL language_code = languages
            | LEFT OUTER JOIN (FROM languages | SORT language_name) ON language_code
            """;
        as(analyzer().addEmployees().addLanguages().query(join + "| INTO dst"), Into.class);
        // The SORT of the main query is not redundant.
        analyzer().addEmployees().addLanguages().error(join + "| SORT language_name | INTO dst", containsString(UNBOUNDED_SORT_PREFIX));
    }

    public void testSortThatAnAggregationMakesRedundantIsAnEligibleSource() {
        intoOfEmployees("FROM employees | SORT emp_no | STATS c = COUNT(*) BY gender | INTO dst");
    }

    public void testSortBoundedByAnInferenceCommandIsAnEligibleSource() {
        String query = """
            FROM books METADATA _score
            | SORT _score DESC
            | RERANK "food" ON title WITH { "inference_id" : "reranking-inference-id" }
            | INTO dst
            """;
        as(analyzer().addIndex("books", "mapping-books.json").addAnalysisTestsInferenceResolution().query(query), Into.class);
        assertWarnings("INTO dropped metadata column [_score] from the rows it writes");
    }

    public void testSortBeforeDecisionIsBoundedByItsRowLimit() {
        assumeTrue("DECISION command required", EsqlCapabilities.Cap.DECISION_COMMAND.isEnabled());
        String query = """
            FROM books
            | SORT title
            | DECISION p = PREDICATE("Is it about food?") ON title WITH { "inference_id" : "decision-inference-id" }
            | INTO dst
            """;
        as(
            analyzer().addIndex("books", "mapping-books.json")
                .addAnalysisTestsInferenceResolution()
                .minimumTransportVersion(TransportVersion.current())
                .query(query),
            Into.class
        );
    }

    public void testExternalSourceIsAnEligibleSource() {
        Attribute year = new ReferenceAttribute(Source.EMPTY, "year", DataType.INTEGER);
        List<Attribute> output = List.of(year);
        String location = "s3://bucket/data.parquet";
        var metadata = new SimpleSourceMetadata(ExternalSchema.fieldsOf(output), "parquet", location, null, null, Map.of(), Map.of());
        var external = new ExternalRelation(Source.EMPTY, location, metadata, output, FileList.UNRESOLVED, Map.of());
        Failures failures = new Failures();
        new Into(Source.EMPTY, external, "dst", IntoOptions.DEFAULT).postAnalysisVerification(failures);
        assertThat(failures.failures(), empty());
    }

    public void testUnsupportedSourceIsRejected() {
        var stub = new StubRelation(Source.EMPTY, List.of(new ReferenceAttribute(Source.EMPTY, "year", DataType.INTEGER)));
        Failures failures = new Failures();
        new Into(Source.EMPTY, stub, "dst", IntoOptions.DEFAULT).postAnalysisVerification(failures);
        assertThat(failures.failures().stream().map(Failure::message).toList(), equalTo(List.of(Into.UNSUPPORTED_SOURCE)));
    }

    public void testPromqlThatBecomesALocalRelationIsAnEligibleSource() {
        assumeTrue("Requires PROMQL_ABSENT capability", EsqlCapabilities.Cap.PROMQL_ABSENT.isEnabled());
        String range = "start=\"2024-05-10T00:00:00.000Z\" end=\"2024-05-10T00:30:00.000Z\" step=5m";
        Into into = as(analyzer().addK8s().query("PROMQL index=k8s " + range + " result=(absent(vector(1))) | INTO dst"), Into.class);
        assertThat(into.child().anyMatch(LocalRelation.class::isInstance), equalTo(true));
    }

    public void testDescribeIsAnEligibleSource() {
        List<String> queries = List.of(
            "ROW a = 1 | DESCRIBE | INTO dst",
            "FROM employees | DESCRIBE | INTO dst",
            "FROM employees | KEEP emp_no, salary | DESCRIBE | INTO dst"
        );
        for (String query : queries) {
            Into into = intoOfEmployees(query);
            assertThat(query, into.child().anyMatch(LocalRelation.class::isInstance), equalTo(true));
            assertThat(query, into.child().anyMatch(p -> p instanceof Row || p instanceof EsRelation), equalTo(false));
        }
    }

    public void testIdColumnMayBeAString() {
        analyzer().query(randomFrom("ROW _id = \"a\", x = 1 | INTO dst", "ROW _id = null, x = 1 | INTO dst"));
    }

    public void testIdColumnMayBeComputedFromAnotherColumn() {
        analyzer().addEmployees().query("FROM employees | EVAL _id = emp_no::keyword | INTO dst");
    }

    public void testIdColumnMayBeTheIdMetadataField() {
        analyzer().addEmployees().query("FROM employees METADATA _id | INTO dst");
    }

    public void testIdColumnOfAnotherTypeIsRejected() {
        String error = "INTO column [_id] must be of type [keyword] or [text], found [integer]";
        analyzer().error("ROW _id = 1, x = 1 | INTO dst", containsString(error));
        analyzer().addEmployees().error("FROM employees | EVAL _id = emp_no | KEEP _id | INTO dst", containsString(error));
    }

    /** Replace cannot write to a data stream, and keep only sees an existing id in the index that the write goes to. */
    public void testAPolicyOtherThanAbortIsRejectedOnDataStreams() {
        TestAnalyzer analyzer = analyzer().projectMetadata(projectWithDataStream());
        for (String policy : List.of("keep", "replace")) {
            for (String destination : List.of("logs-ds", "logs-ds-alias", BACKING_INDEX, "auto-ds-new")) {
                analyzer.error(
                    "ROW a = 1 | INTO \"" + destination + "\" WITH {\"collisions\": \"" + policy + "\"}",
                    containsString("INTO collisions [" + policy + "] is not supported on data stream [" + destination + "]")
                );
            }
        }
    }

    public void testAPolicyOtherThanAbortIsRejectedOnDateMathDestinationMatchingADataStreamTemplate() {
        TestAnalyzer analyzer = analyzer().projectMetadata(projectWithDataStream());
        for (String policy : List.of("keep", "replace")) {
            analyzer.error(
                "ROW a = 1 | INTO \"<auto-ds-{now/d}>\" WITH {\"collisions\": \"" + policy + "\"}",
                containsString("INTO collisions [" + policy + "] is not supported on data stream [<auto-ds-{now/d}>]")
            );
        }
    }

    public void testAbortIsAllowedOnDataStreams() {
        TestAnalyzer analyzer = analyzer().projectMetadata(projectWithDataStream());
        analyzer.query("ROW @timestamp = NOW(), a = 1 | INTO logs-ds WITH {\"collisions\": \"abort\"}");
        analyzer.query("ROW @timestamp = NOW(), a = 1 | INTO auto-ds-new WITH {\"collisions\": \"abort\"}");
    }

    private static final String BACKING_INDEX = ".ds-logs-ds-2026.01.01-000001";

    /**
     * A data stream {@code logs-ds} with one backing index and an alias {@code logs-ds-alias}, a regular index {@code plain},
     * and a data stream template matching {@code auto-ds-*}, so writing to a missing {@code auto-ds-*} creates a data stream.
     */
    private static ProjectMetadata projectWithDataStream() {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        IndexMetadata backing = IndexMetadata.builder(BACKING_INDEX)
            .settings(settings(IndexVersion.current()).put(IndexMetadata.SETTING_INDEX_HIDDEN, true))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        builder.put(backing, false);
        builder.put(DataStreamTestHelper.newInstance("logs-ds", List.of(backing.getIndex())));
        builder.put("logs-ds-alias", "logs-ds", true, null);
        builder.put(IndexMetadata.builder("plain").settings(settings(IndexVersion.current())).numberOfShards(1).numberOfReplicas(0));
        builder.put(
            "auto-ds-template",
            ComposableIndexTemplate.builder()
                .indexPatterns(List.of("auto-ds-*"))
                .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                .build()
        );
        return builder.build();
    }

    public void testUnknownColumnIsRejectedUnderStrictDynamic() {
        TestAnalyzer analyzer = analyzer().projectMetadata(projectWithDestinations());
        String error = "INTO cannot write column [nope]: [strict] does not map it and its root object is [dynamic: strict]";
        analyzer.error("ROW k = \"a\", nope = 1 | INTO strict", containsString(error));
    }

    public void testUnknownColumnIsAWarningUnderFalseDynamic() {
        analyzer().projectMetadata(projectWithDestinations()).query("ROW k = \"a\", nope = 1 | INTO loose");
        assertWarnings(
            "INTO column [nope] is not mapped in [loose] and will not be indexed, as [loose] is configured with [dynamic: false]"
        );
    }

    public void testMetadataColumnsAreDroppedWithAWarning() {
        Into into = intoOfDestinations("ROW k = \"a\", _source = 1, _score = 2.0 | INTO strict");
        assertThat(into.child().output().stream().map(Attribute::name).toList(), equalTo(List.of("k")));
        assertWarnings("INTO dropped metadata columns [_source, _score] from the rows it writes");
    }

    public void testIdColumnIsKeptAndDropsNothing() {
        Into into = intoOfDestinations("ROW k = \"a\", _id = \"1\" | INTO strict");
        assertThat(into.child().output().stream().map(Attribute::name).toList(), equalTo(List.of("k", "_id")));
    }

    public void testMissingDestinationWithoutTemplateIsNotChecked() {
        Into into = intoOfDestinations("ROW anything = 1.5 | INTO fresh");
        assertThat(into.destination(), equalTo("fresh"));
    }

    private Into intoOfEmployees(String query) {
        return as(analyzer().addEmployees().query(query), Into.class);
    }

    private Into intoOfDestinations(String query) {
        return as(analyzer().projectMetadata(projectWithDestinations()).query(query), Into.class);
    }

    private static ProjectMetadata projectWithDestinations() {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        builder.put(index("strict", """
            {"dynamic": "strict", "properties": {
              "k": {"type": "keyword"}, "l": {"type": "long"},
              "amd": {"type": "aggregate_metric_double", "metrics": ["max"], "default_metric": "max"}
            }}"""));
        builder.put(index("loose", """
            {"dynamic": false, "properties": {"k": {"type": "keyword"}}}"""));
        return builder.build();
    }

    private static IndexMetadata.Builder index(String name, String mapping) {
        return IndexMetadata.builder(name)
            .settings(settings(IndexVersion.current()))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putMapping(mapping);
    }
}
