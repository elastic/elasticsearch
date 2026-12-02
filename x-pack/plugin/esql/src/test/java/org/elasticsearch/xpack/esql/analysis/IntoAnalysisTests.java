/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.junit.Before;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class IntoAnalysisTests extends AnalyzerTestCase {
    public IntoAnalysisTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requiresIntoCommand() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
    }

    public void testNoImplicitLimitAdded() {
        for (String query : List.of("ROW a = 1 | INTO dst", "FROM employees | KEEP emp_no | INTO dst")) {
            Into into = as(analyzer().addEmployees().query(query), Into.class);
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

    public void testUnsupportedSources() {
        String error = "INTO currently only supports ROW or local FROM as a source, without FORK";
        analyzer().addK8s().error("TS k8s | INTO dst", containsString(error));
        analyzer().addIndex("remote:employees", "mapping-default.json").error("FROM remote:employees | INTO dst", containsString(error));
        analyzer().error("ROW a = 1 | FORK (WHERE true) (WHERE false) | INTO dst", containsString(error));
    }

    public void testSortWithLimitIsAnEligibleSource() {
        Into into = as(analyzer().addEmployees().query("FROM employees | SORT emp_no | LIMIT 10 | INTO dst"), Into.class);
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
    }

    public void testSortThatAnAggregationMakesRedundantIsAnEligibleSource() {
        as(analyzer().addEmployees().query("FROM employees | SORT emp_no | STATS c = COUNT(*) BY gender | INTO dst"), Into.class);
    }

    public void testUnsupportedSourcesBelowDescribeAreRejected() {
        String error = Into.UNSUPPORTED_SOURCE;
        analyzer().error("ROW a = 1 | FORK (WHERE true) (WHERE false) | DESCRIBE | INTO dst", containsString(error));
        analyzer().addK8s().error("TS k8s | DESCRIBE | INTO dst", containsString(error));
        analyzer().addIndex("remote:employees", "mapping-default.json")
            .error("FROM remote:employees | DESCRIBE | INTO dst", containsString(error));
    }

    public void testDescribeIsAnEligibleSource() {
        List<String> queries = List.of(
            "ROW a = 1 | DESCRIBE | INTO dst",
            "FROM employees | DESCRIBE | INTO dst",
            "FROM employees | KEEP emp_no, salary | DESCRIBE | INTO dst"
        );
        for (String query : queries) {
            Into into = as(analyzer().addEmployees().query(query), Into.class);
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

    public void testIncompatibleColumnIsRejectedAtTheIntoCommand() {
        TestAnalyzer analyzer = analyzer().projectMetadata(projectWithDestinations()).stripErrorPrefix(true);
        String error = "INTO cannot write column [amd] of type [integer] to field [amd] of type [aggregate_metric_double] in [strict]";
        analyzer.error("ROW amd = 1 | INTO strict", equalTo("1:15: " + error));
        analyzer.error("ROW amd = 1 | INTO strict WITH {\"keep_going\": true}", equalTo("1:15: " + error));
    }

    public void testLossyColumnIsRejectedWithACastHint() {
        TestAnalyzer analyzer = analyzer().projectMetadata(projectWithDestinations());
        analyzer.error(
            "ROW l = 1.5 | INTO strict",
            containsString("INTO cannot write column [l] of type [double] to field [l] of type [long] in [strict] without losing")
        );
        analyzer.error("ROW l = 1.5 | INTO strict", containsString("use TO_LONG(l)"));
        Into into = as(analyzer.query("ROW l = TO_LONG(1.5) | INTO strict"), Into.class);
        assertThat(into.destination(), equalTo("strict"));
    }

    public void testUnknownColumnIsRejectedUnderStrictDynamic() {
        TestAnalyzer analyzer = analyzer().projectMetadata(projectWithDestinations());
        String error = "INTO cannot write column [nope]: [strict] does not map it and its mapping is [dynamic: strict]";
        analyzer.error("ROW k = \"a\", nope = 1 | INTO strict", containsString(error));
        analyzer.error("ROW k = \"a\", nope = 1 | INTO strict WITH {\"keep_going\": true}", containsString(error));
    }

    public void testUnknownColumnIsAWarningUnderFalseDynamic() {
        analyzer().projectMetadata(projectWithDestinations()).query("ROW k = \"a\", nope = 1 | INTO loose");
        assertWarnings("INTO column [nope] is not mapped in [loose] and will not be indexed");
    }

    public void testMetadataColumnsAreDroppedWithAWarning() {
        Into into = as(
            analyzer().projectMetadata(projectWithDestinations()).query("ROW k = \"a\", _source = 1, _score = 2.0 | INTO strict"),
            Into.class
        );
        assertThat(into.child().output().stream().map(Attribute::name).toList(), equalTo(List.of("k")));
        assertWarnings("INTO dropped metadata columns [_source, _score] from the rows it writes");
    }

    public void testIdColumnIsKeptAndDropsNothing() {
        Into into = as(analyzer().projectMetadata(projectWithDestinations()).query("ROW k = \"a\", _id = \"1\" | INTO strict"), Into.class);
        assertThat(into.child().output().stream().map(Attribute::name).toList(), equalTo(List.of("k", "_id")));
    }

    public void testMissingDestinationWithoutTemplateIsNotChecked() {
        Into into = as(analyzer().projectMetadata(projectWithDestinations()).query("ROW anything = 1.5 | INTO fresh"), Into.class);
        assertThat(into.destination(), equalTo("fresh"));
    }

    public void testMissingDestinationIsCheckedAgainstItsTemplate() {
        analyzer().projectMetadata(projectWithDestinations())
            .error(
                "ROW l = \"x\", nope = 1 | INTO templated-new",
                containsString("INTO cannot write column [nope]: [templated-new] does not map it and its mapping is [dynamic: strict]")
            );
    }

    /**
     * {@code strict} has a {@code dynamic: strict} mapping, {@code loose} a {@code dynamic: false} one, and a template with a
     * strict mapping matches {@code templated-*}. Nothing matches {@code fresh}.
     */
    private static ProjectMetadata projectWithDestinations() {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        builder.put(index("strict", """
            {"dynamic": "strict", "properties": {
              "k": {"type": "keyword"}, "l": {"type": "long"},
              "amd": {"type": "aggregate_metric_double", "metrics": ["max"], "default_metric": "max"}
            }}"""));
        builder.put(index("loose", """
            {"dynamic": false, "properties": {"k": {"type": "keyword"}}}"""));
        try {
            builder.put(
                "templated",
                ComposableIndexTemplate.builder()
                    .indexPatterns(List.of("templated-*"))
                    .template(
                        Template.builder()
                            .mappings(new CompressedXContent("{\"dynamic\": \"strict\", \"properties\": {\"l\": {\"type\": \"keyword\"}}}"))
                    )
                    .build()
            );
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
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
