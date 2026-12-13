/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.promql;

import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.analysis.InSubqueryResolver;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor.TimestampBounds;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.promql.TranslatePromqlToEsqlPlan;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.parser.promql.PromqlAstTests;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.promql.CountValuesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.Selector;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;

public class PromqlVerifierTests extends ESTestCase {

    private final TestAnalyzer tsdb = analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
        .stripErrorPrefix(true)
        .unmappedResolution(UnmappedResolution.NULLIFY);

    public void testPredictLinearArguments() {
        tsdb.error(
            "PROMQL index=test step=5m predict_linear(network.bytes_in[5m])",
            ParsingException.class,
            containsString("Invalid number of parameters for function [predict_linear], required [2], found [1]")
        );
        tsdb.error(
            "PROMQL index=test step=5m predict_linear(network.bytes_in[5m], network.bytes_in)",
            containsString("expected type scalar in call to function [predict_linear], got instant_vector")
        );
    }

    /**
     * An {@code or} below a function is nested, even when it equals one of the top-level chain: the chain is a set of nodes,
     * not of equal expressions. Accepting it as part of the chain failed the translation with a 500; the nested {@code or}
     * translates as one of its own.
     */
    public void testNestedUnionEqualToTopLevelUnionTranslates() {
        String ab = "network.bytes_in or network.connections";
        String sumAb = "sum by (host) (network.bytes_in) or sum by (host) (network.connections)";
        String abc = "network.bytes_in or network.connections or network.bytes_out";
    }

    public void testCountValuesAcceptsParenthesizedLabel() {
        assertTrue(resolvePromqlWithoutTranslation("PROMQL index=test step=5m count_values((\"v\"), network.connections)").resolved());
    }

    public void testCountValuesValueLabelSurvivesRewrites() {
        CountValuesAggregate countValues = promqlPlanWithoutTranslation("count_values(\"v\", network.connections)").collect(
            CountValuesAggregate.class
        ).getFirst();
        Attribute valueLabel = countValues.valueLabel();
        assertNotNull(valueLabel);
        assertEquals("v", valueLabel.name());
        assertEquals(List.of(valueLabel), countValues.output());
        CountValuesAggregate replaced = countValues.replaceChild(countValues.child());
        assertEquals(valueLabel.id(), replaced.valueLabel().id());
        assertEquals(countValues, replaced);
    }

    /** A selector below {@code count_values} matches the stored label, not the value label of the same name. */
    public void testSelectorBelowCountValuesBindsToStoredLabel() {
        Expression matched = promqlPlanWithoutTranslation("sum by (host) (count_values(\"host\", network.connections{host=\"a\"}))")
            .collect(Selector.class)
            .getFirst()
            .labels()
            .stream()
            .filter(l -> l instanceof Attribute a && a.name().equals("host"))
            .findFirst()
            .orElseThrow();
        assertThat(matched, instanceOf(FieldAttribute.class));
    }

    /**
     * Batch test for analysis-level invalid queries. Each bare PromQL expression is wrapped in
     * "PROMQL index=test step=5m (%s)" and expected to throw during analysis (either a
     * {@link org.elasticsearch.xpack.esql.parser.ParsingException} for arity errors or a
     * {@link org.elasticsearch.xpack.esql.VerificationException} for type/semantic errors).
     */
    public void testUnsupportedQueries() throws Exception {
        List<Tuple<String, Integer>> lines = PromqlAstTests.readQueries("/promql/grammar/queries-invalid-verifier.promql");
        for (Tuple<String, Integer> line : lines) {
            String q = line.v1();
            String promqlQuery = String.format(java.util.Locale.ROOT, "PROMQL index=test step=5m (%s)", q);
            try {
                tsdb.query(promqlQuery);
                fail("Expected exception for query on line " + line.v2() + ": [" + q + "] but none was thrown");
            } catch (ParsingException | VerificationException e) {
                // Expected — analysis should reject this query
            }
        }
    }

    private static final String ABSENT_RANGE = "PROMQL index=test start=\"2025-10-31T00:00:00Z\" end=\"2025-10-31T01:00:00Z\" step=5m ";

    public void testAbsentArity() {
        tsdb.error(
            ABSENT_RANGE + "absent()",
            ParsingException.class,
            containsString("Invalid number of parameters for function [absent], required [1], found [0]")
        );
        tsdb.error(
            ABSENT_RANGE + "absent(network.bytes_in, network.bytes_out)",
            ParsingException.class,
            containsString("Invalid number of parameters for function [absent], required [1], found [2]")
        );
    }

    public void testAbsentArgumentType() {
        tsdb.error(
            ABSENT_RANGE + "absent(network.bytes_in[5m])",
            containsString("expected type instant_vector in call to function [absent], got range_vector")
        );
        tsdb.error(ABSENT_RANGE + "absent(1)", containsString("expected type instant_vector in call to function [absent], got scalar"));
    }

    public void testAbsentRequiresTimeRange() {
        tsdb.error(
            "PROMQL index=test step=5m absent(network.bytes_in)",
            containsString(
                "[absent] requires a time range ([start] and [end], [time], or a @timestamp range filter) at this time "
                    + "[absent(network.bytes_in)]"
            )
        );
        tsdb.error(
            "PROMQL index=test step=5m sum(network.bytes_in) or absent(network.bytes_out)",
            containsString("[absent] requires a time range")
        );
    }

    public void testAbsentTimeRangeFromRequestBounds() {
        var now = Instant.now();
        var plan = analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .timestampBounds(new TimestampBounds(now.minus(1, ChronoUnit.HOURS), now))
            .query("PROMQL index=test step=5m absent(network.bytes_in)");
        assertTrue(plan.resolved());
    }

    public void testAbsentInstantQueryResolves() {
        assertTrue(tsdb.query("PROMQL index=test time=\"2025-10-31T00:00:00Z\" absent(network.bytes_in)").resolved());
    }

    public void testAbsentWithSourceBackedBinaryOperandRejected() {
        for (String expression : List.of(
            "absent(network.bytes_in) + network.bytes_out",
            "network.bytes_out * absent(network.bytes_in)",
            "absent(network.bytes_in) + absent(network.bytes_out)",
            "sum(network.bytes_out) == bool absent(network.bytes_in)"
        )) {
            tsdb.error(
                ABSENT_RANGE + expression,
                containsString("[absent] as an operand of a binary operator whose other operand reads data is not supported at this time")
            );
        }
    }

    public void testAbsentWithScalarOrSetOperandResolves() {
        for (String expression : List.of(
            "absent(network.bytes_in) * 2",
            "absent(network.bytes_in) == 1",
            "absent(network.bytes_in) or vector(0)",
            "network.bytes_out or absent(network.bytes_in)",
            "sum by (host) (network.bytes_out) or absent(network.bytes_in{host=\"nope\"})"
        )) {
            assertTrue(expression, tsdb.query(ABSENT_RANGE + expression).resolved());
        }
    }

    public void testAbsentLabelCollidingWithBuiltInColumnRejected() {
        tsdb.error(
            ABSENT_RANGE + "absent(network.bytes_in{step=\"a\"})",
            containsString("label [step] collides with the built-in [step] output column")
        );
        tsdb.error(
            ABSENT_RANGE + "result=(absent(network.bytes_in{result=\"ok\"}))",
            containsString("label [result] collides with the built-in [result] output column")
        );
    }

    public void testRelabelOverAbsentResolves() {
        for (String expression : List.of(
            "label_replace(absent(network.bytes_in{host=\"a\"}), \"dst\", \"$1\", \"host\", \"(.*)\")",
            "label_replace(absent(network.bytes_in{host=\"a\"}), \"host\", \"b\", \"host\", \"(.*)\")",
            "topk(1, label_replace(absent(network.bytes_in{host=\"a\"}), \"dst\", \"$1\", \"host\", \"(.*)\"))"
        )) {
            assertTrue(expression, tsdb.query(ABSENT_RANGE + expression).resolved());
        }
    }

    public void testRelabelOverAbsentCollidingWithBuiltInColumnRejected() {
        tsdb.error(
            ABSENT_RANGE + "label_replace(absent(network.bytes_in{host=\"a\"}), \"step\", \"$1\", \"host\", \"(.*)\")",
            containsString("label [step] collides with the built-in [step] output column")
        );
    }

    public void testByGroupingOverAbsentKeepsDerivedLabel() {
        var plan = tsdb.query(ABSENT_RANGE + "sum by (job) (absent(network.bytes_in{job=\"a\"}))");
        assertTrue(plan.resolved());
        assertThat(plan.output().stream().map(Attribute::name).toList(), hasItem("job"));
    }

    /**
     * A label is text in the label container whatever the type of its dimension, so absent's written label lines up with it, and
     * the result reads it back as the dimension's type.
     */
    public void testOrWithAbsentOverNonKeywordLabelLinesUp() {
        var plan = analyzer().addIndex("test", "promql-long-dimension-mappings.json", IndexMode.TIME_SERIES)
            .query(ABSENT_RANGE + "sum by (shard) (load) or absent(load{shard=\"7\"})");
        assertTrue(plan.resolved());
        Attribute shard = plan.output().stream().filter(a -> a.name().equals("shard")).findFirst().orElseThrow();
        assertEquals(DataType.LONG, shard.dataType());
    }

    /**
     * Analyzes a PromQL query up to (and including) PromQL reference resolution and verification, but stops before the PromQL
     * plan is lowered to ESQL. This exposes the resolved-but-not-translated {@link PromqlCommand} so tests can assert how
     * references bound - which translation would otherwise erase (it re-links columns by name, masking mis-bindings).
     */
    private LogicalPlan resolvePromqlWithoutTranslation(String query) {
        LogicalPlan parsed = InSubqueryResolver.resolve(EsqlTestUtils.TEST_PARSER.parseQuery(query));
        return new ResolveOnlyAnalyzer(tsdb.buildContext()).resolve(parsed);
    }

    /** The resolved-but-not-translated PromQL plan of {@code PROMQL index=test step=5m <promql>}. */
    private LogicalPlan promqlPlanWithoutTranslation(String promql) {
        return resolvePromqlWithoutTranslation("PROMQL index=test step=5m " + promql).collect(PromqlCommand.class).getFirst().promqlPlan();
    }

    /**
     * An {@link Analyzer} that runs only the first analyzer batch, with the PromQL→ESQL {@link TranslatePromqlToEsqlPlan}
     * translation rule removed. The result keeps the PromQL plan resolved and verified but un-lowered.
     */
    private static final class ResolveOnlyAnalyzer extends Analyzer {
        ResolveOnlyAnalyzer(AnalyzerContext context) {
            super(context, EsqlTestUtils.TEST_VERIFIER);
        }

        LogicalPlan resolve(LogicalPlan plan) {
            return execute(plan);
        }

        @Override
        protected List<Batch<LogicalPlan>> batches() {
            Batch<LogicalPlan> first = super.batches().iterator().next();
            @SuppressWarnings({ "rawtypes", "unchecked" })
            Rule<?, LogicalPlan>[] withoutTranslation = Arrays.stream(first.rules())
                .filter(rule -> rule instanceof TranslatePromqlToEsqlPlan == false)
                .toArray(Rule[]::new);
            return List.of(first.with(withoutTranslation));
        }
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testVectorScalarArithmeticOnEmptyIndexReturnsEmptyLocalRelation() {
        TestAnalyzer analyzer = analyzer().addEmptyIndex();
        for (String timing : List.of("time=\"2025-01-01T00:00:00Z\"", "step=5m")) {
            for (String expression : List.of("test_metric * 2", "2 * test_metric", "rate(test_metric[5m]) * 2")) {
                var plan = analyzer.query("PROMQL index=empty_index " + timing + " (" + expression + ")");
                var localRelations = plan.collect(LocalRelation.class);
                assertThat(expression, localRelations, hasSize(1));
                assertTrue(expression, localRelations.getFirst().hasEmptySupplier());
            }
        }
    }
}
