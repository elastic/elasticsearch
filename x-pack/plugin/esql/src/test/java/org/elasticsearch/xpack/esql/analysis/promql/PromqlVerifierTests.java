/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.promql;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.analysis.InSubqueryResolver;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor.TimestampBounds;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.DateEsField;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.KeywordEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.AbstractTimeSeriesMetadataFunction;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.promql.TranslatePromqlToEsqlPlan;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.parser.promql.PromqlAstTests;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.promql.AcrossSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.promql.CountValuesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.promql.MetadataManipulationFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plan.logical.promql.SortByLabelFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.Selector;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.configuration;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

public class PromqlVerifierTests extends ESTestCase {

    private final TestAnalyzer tsdb = analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
        .stripErrorPrefix(true)
        .unmappedResolution(UnmappedResolution.NULLIFY);

    /** A cluster with a node that does not know the label container functions, which still rejects the shapes that take them. */
    private final TestAnalyzer mixedTsdb = analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
        .stripErrorPrefix(true)
        .unmappedResolution(UnmappedResolution.NULLIFY)
        .minimumTransportVersion(TransportVersionUtils.getPreviousVersion(AbstractTimeSeriesMetadataFunction.ENABLE_TSMETADATA_FN));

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
        for (String horizon : List.of("time()", "scalar(sum(network.bytes_in))")) {
            tsdb.error(
                "PROMQL index=test step=5m predict_linear(network.bytes_in[5m], " + horizon + ")",
                containsString("expected literal parameter in call to function [predict_linear]")
            );
        }
    }

    public void testPromqlRangeVector() {
        tsdb.error(
            "PROMQL index=test step=5m network.bytes_in[5m]",
            equalTo("1:27: invalid expression type \"range vector\" for range query, must be scalar or instant vector")
        );
    }

    /**
     * Prometheus answers an instant query over a range vector with a matrix of the raw samples in the window; nothing
     * produces that here yet, so the shape is a rejection rather than a plan that fails in the optimizer.
     */
    public void testPromqlRangeVectorInstantQuery() {
        tsdb.error(
            "PROMQL index=test time=\"2025-10-31T00:00:00Z\" network.bytes_in[5m]",
            equalTo("1:47: range vector results are not supported at this time [network.bytes_in[5m]]")
        );
        tsdb.error(
            "PROMQL index=test time=\"2025-10-31T00:00:00Z\" (network.bytes_in[5m] offset 1m)",
            containsString("range vector results are not supported at this time [network.bytes_in[5m] offset 1m]")
        );
    }

    public void testPromqlRangeVectorBinaryExpression() {
        tsdb.error(
            "PROMQL index=test step=5m max(network.bytes_in[5m] / network.bytes_in[10m])",
            equalTo(
                "1:31: binary expression must contain only scalar and instant vector types\n"
                    + "line 1:54: binary expression must contain only scalar and instant vector types"
            )
        );
    }

    public void testPromqlIllegalNameLabelMatcher() {
        tsdb.error(
            "PROMQL index=test step=5m (avg({__name__=~\".*foo.*\"}))",
            containsString("regex label selectors on __name__ are not supported at this time")
        );
    }

    /**
     * Prometheus reads {@code {__name__!="m"}} as every metric but {@code m}; a selector here reads one metric field, so
     * the shape is rejected rather than silently read as the metric it excludes.
     */
    public void testPromqlNegativeNameLabelMatcher() {
        tsdb.error(
            "PROMQL index=test step=5m ({__name__!=\"network.bytes_in\",pod=\"p1\"})",
            containsString(
                "negative label selectors on __name__ are not supported at this time [{__name__!=\"network.bytes_in\",pod=\"p1\"}]"
            )
        );
        tsdb.error(
            "PROMQL index=test step=5m (sum_over_time({__name__!=\"network.bytes_in\",pod=\"p1\"}[5m] offset 1m))",
            containsString("negative label selectors on __name__ are not supported at this time")
        );
    }

    /**
     * The parser takes the metric from the first {@code __name__} matcher, so every one is checked, not only the last: a
     * negative or regex name matcher before a plain one would otherwise pass and be read as the metric.
     */
    public void testPromqlEveryNameLabelMatcherIsChecked() {
        tsdb.error(
            "PROMQL index=test step=5m ({__name__!=\"network.bytes_out\",__name__=\"network.bytes_in\"})",
            containsString("negative label selectors on __name__ are not supported at this time")
        );
        tsdb.error(
            "PROMQL index=test step=5m ({__name__=~\"network.*\",__name__=\"network.bytes_in\"})",
            containsString("regex label selectors on __name__ are not supported at this time")
        );
    }

    public void testPromqlSubquery() {
        tsdb.error(
            "PROMQL index=test step=5m (avg(rate(network.bytes_in[5m:])))",
            equalTo("1:37: Subquery queries are not supported at this time [network.bytes_in[5m:]]")
        );
        tsdb.error(
            "PROMQL index=test step=5m (avg(rate(network.bytes_in[5m:1m])))",
            equalTo("1:37: Subquery queries are not supported at this time [network.bytes_in[5m:1m]]")
        );
    }

    @AwaitsFix(
        bugUrl = "Doesn't parse: line 1:27: Invalid query 'method_code_http_errors_rate5m{code=\"500\"}'"
            + "[ValueExpressionContext] given; expected Expression but found InstantSelector"
    )
    public void testPromqlVectorMatching() {
        tsdb.error(
            "PROMQL index=test step=5m (method_code_http_errors_rate5m{code=\"500\"} / ignoring(code) method_http_requests_rate5m)",
            equalTo("")
        );
        tsdb.error(
            "PROMQL index=test step=5m (method_code_http_errors_rate5m / ignoring(code) group_left method_http_requests_rate5m)",
            equalTo("")
        );
    }

    public void testPromqlModifier() {
        // Offset modifiers are now supported via a constant time shift; only the `@` modifier remains unsupported.
        tsdb.error(
            "PROMQL index=test step=5m start=0 end=1 (avg(foo @ start()))",
            equalTo("1:46: @ modifiers are not supported at this time [foo @ start()]")
        );
    }

    public void testPromqlHeterogeneousOffsetBinaryExpression() {
        // Both operands are source-backed and get merged into a single time-series aggregate, which cannot carry
        // two different offsets. `or` (UNION) translates to independent branches and is therefore allowed.
        mixedTsdb.error(
            "PROMQL index=test step=5m (network.bytes_in - network.bytes_in offset 1d)",
            containsString("binary expressions with different offsets are not supported at this time")
        );
    }

    public void testLogicalSetBinaryOperators() {
        List.of("and", "unless").forEach(op -> {
            // metric op metric: and/unless (INTERSECT/SUBTRACT) are not supported yet.
            mixedTsdb.error(
                "PROMQL index=test step=5m foo " + op + " bar",
                containsString("set operator [" + op + "] is not supported at this time")
            );
            // Any scalar operand is illegal in PromQL itself; this takes precedence over the unsupported-op message.
            // scalar op scalar
            tsdb.error(
                "PROMQL index=test step=5m 1 " + op + " 1",
                containsString("set operator \"" + op + "\" not allowed in binary scalar expression")
            );
            // metric op scalar and scalar op metric
            tsdb.error(
                "PROMQL index=test step=5m network.bytes_in " + op + " 1",
                containsString("set operator \"" + op + "\" not allowed in binary scalar expression")
            );
            tsdb.error(
                "PROMQL index=test step=5m 1 " + op + " network.bytes_in",
                containsString("set operator \"" + op + "\" not allowed in binary scalar expression")
            );
        });
    }

    public void testUnionBetweenInstantVectorsIsSupported() {
        // Top-level `or` (UNION) between two instant vectors is supported.
        assertTrue(tsdb.query("PROMQL index=test step=5m network.bytes_in or network.connections").resolved());
        // Left-associative chain of unions is also supported.
        assertTrue(tsdb.query("PROMQL index=test step=5m network.bytes_in or network.bytes_out or network.connections").resolved());
        // Common fallback idioms.
        assertTrue(tsdb.query("PROMQL index=test step=5m rate(network.bytes_in[5m]) or irate(network.bytes_in[5m])").resolved());
        assertTrue(tsdb.query("PROMQL index=test step=5m sum(rate(network.bytes_in[5m])) or vector(0)").resolved());
    }

    public void testUnionWithScalarOperandIsRejected() {
        // Scalar operands are illegal for set operators in PromQL itself (not just our implementation), so the
        // message mirrors Prometheus and does not imply the shape might be supported later.
        tsdb.error("PROMQL index=test step=5m 1 or 1", containsString("set operator \"or\" not allowed in binary scalar expression"));
        tsdb.error(
            "PROMQL index=test step=5m network.bytes_in or 1",
            containsString("set operator \"or\" not allowed in binary scalar expression")
        );
        tsdb.error(
            "PROMQL index=test step=5m 1 or network.bytes_in",
            containsString("set operator \"or\" not allowed in binary scalar expression")
        );
        // expr or 0 must still fail (0 is a scalar), while expr or vector(0) is allowed.
        tsdb.error(
            "PROMQL index=test step=5m network.bytes_in or 0",
            containsString("set operator \"or\" not allowed in binary scalar expression")
        );
    }

    /**
     * A scalar operand of a set operator is illegal in PromQL whatever its metric: Prometheus rejects it when it parses the
     * query. A {@code scalar()} of a metric no index maps is not resolved when the command is verified, and with the time
     * series metadata functions it is a scalar by its type all the same: on either side, behind an empty matching list, in an
     * arithmetic between scalars, at the top level and below it.
     */
    public void testSetOperatorWithScalarOfUnmappedMetricIsRejected() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        TestAnalyzer analyzer = analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .unmappedResolution(UnmappedResolution.NULLIFY)
            .minimumTransportVersion(TransportVersion.current());
        String scalar = "scalar(does_not_exist)";
        for (String op : List.of("and", "unless", "or")) {
            for (String query : List.of(
                "network.bytes_in " + op + " " + scalar,
                scalar + " " + op + " network.bytes_in",
                scalar + " " + op + " " + scalar,
                "network.bytes_in " + op + " on () " + scalar,
                "network.bytes_in " + op + " ignoring () " + scalar,
                "network.bytes_in " + op + " (" + scalar + " + 1)",
                "(" + scalar + " + 1) " + op + " network.bytes_in",
                "sum(network.bytes_in " + op + " " + scalar + ")",
                "network.connections or (network.bytes_in " + op + " " + scalar + ")",
                "network.connections or network.bytes_in " + op + " " + scalar
            )) {
                analyzer.error(
                    "PROMQL index=test step=5m " + query,
                    allOf(
                        containsString("Found 1 problem"),
                        containsString("set operator \"" + op + "\" not allowed in binary scalar expression")
                    )
                );
            }
            // Matching labels beside a scalar are rejected first, by the parser, as Prometheus reports them first.
            for (String modifier : List.of("on (pod)", "ignoring (pod)")) {
                analyzer.error(
                    "PROMQL index=test step=5m network.bytes_in " + op + " " + modifier + " " + scalar,
                    ParsingException.class,
                    containsString("Vector matching only allowed between instant vectors")
                );
            }
        }
    }

    /**
     * Without the time series metadata functions a set operator beside a {@code scalar()} of a metric no index maps is verified as
     * it was before them, when only a resolved operand counted as a scalar: {@code and} and {@code unless} are rejected as
     * unsupported, and {@code or} passes at the top level and is rejected below it like any nested {@code or}.
     */
    public void testSetOperatorWithScalarOfUnmappedMetricWithoutContainerFunctions() {
        String scalar = "scalar(does_not_exist)";
        for (String op : List.of("and", "unless")) {
            for (String query : List.of(
                "network.bytes_in " + op + " " + scalar,
                scalar + " " + op + " network.bytes_in",
                "network.bytes_in " + op + " on () " + scalar,
                "network.bytes_in " + op + " (" + scalar + " + 1)",
                "sum(network.bytes_in " + op + " " + scalar + ")"
            )) {
                mixedTsdb.error(
                    "PROMQL index=test step=5m " + query,
                    containsString("set operator [" + op + "] is not supported at this time")
                );
            }
        }
        for (String query : List.of(
            "network.bytes_in or " + scalar,
            "network.bytes_in or on () " + scalar,
            "network.bytes_in or (" + scalar + " + 1)",
            "network.connections or network.bytes_in or " + scalar
        )) {
            assertTrue(query, mixedTsdb.query("PROMQL index=test step=5m " + query).resolved());
        }
        mixedTsdb.error(
            "PROMQL index=test step=5m sum(network.bytes_in or " + scalar + ")",
            containsString("set operator [or] is only supported at the top-level at this time")
        );
    }

    public void testNestedUnionIsRejected() {
        // `or` is only supported at the top level; nested inside an aggregation it is rejected.
        mixedTsdb.error(
            "PROMQL index=test step=5m sum(network.bytes_in or network.connections)",
            containsString("set operator [or] is only supported at the top-level at this time")
        );
    }

    /**
     * An {@code or} below a function is nested, even when it equals one of the top-level chain: the chain is a set of nodes,
     * not of equal expressions. Accepting it failed the translation with a 500. Where the time series metadata functions are on
     * the nested {@code or} translates; nodes without them reject it.
     */
    public void testNestedUnionEqualToTopLevelUnionIsRejected() {
        String ab = "network.bytes_in or network.connections";
        String sumAb = "sum by (host) (network.bytes_in) or sum by (host) (network.connections)";
        String abc = "network.bytes_in or network.connections or network.bytes_out";
        TestAnalyzer currentNodes = analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .unmappedResolution(UnmappedResolution.NULLIFY)
            .minimumTransportVersion(TransportVersion.current());
        TestAnalyzer oldNodes = analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .unmappedResolution(UnmappedResolution.NULLIFY)
            .minimumTransportVersion(TransportVersionUtils.getPreviousVersion(AbstractTimeSeriesMetadataFunction.ENABLE_TSMETADATA_FN));
        for (String query : List.of(
            "(" + ab + ") or abs(" + ab + ")",
            "(" + ab + ") or ceil(" + ab + ")",
            "(" + ab + ") or -(" + ab + ")",
            ab + " or abs(" + ab + ")",
            "(" + sumAb + ") or abs(" + sumAb + ")",
            "(" + abc + ") or abs(" + abc + ")"
        )) {
            if (EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled()) {
                assertTrue(query, currentNodes.query("PROMQL index=test step=5m " + query).resolved());
            }
            oldNodes.error(
                "PROMQL index=test step=5m " + query,
                containsString("set operator [or] is only supported at the top-level at this time")
            );
        }
    }

    /**
     * Without the time series metadata functions an {@code or} with matching modifiers is rejected where it stands, and the
     * {@code or} chain below it still counts as top-level, as it did before the functions existed: one problem, not one more
     * for each {@code or} of the chain.
     */
    public void testMatchedUnionOverUnionChainIsOneProblem() {
        TestAnalyzer oldNodes = analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .unmappedResolution(UnmappedResolution.NULLIFY)
            .minimumTransportVersion(TransportVersionUtils.getPreviousVersion(AbstractTimeSeriesMetadataFunction.ENABLE_TSMETADATA_FN));
        for (String modifier : List.of("on (pod)", "ignoring (pod)")) {
            oldNodes.error(
                "PROMQL index=test step=5m network.bytes_in or "
                    + modifier
                    + " (network.bytes_out or network.connections or network.bytes_in)",
                allOf(containsString("Found 1 problem"), containsString("set operator [or] with on/ignoring is not supported at this time"))
            );
        }
    }

    public void testUnionBranchLimit() {
        // A union chain becomes one UnionAll, capped by the cluster max_branch_count_per_merge when no pragma is set.
        int maxOperands = EsqlFlags.ESQL_MAX_BRANCH_COUNT_PER_MERGE.getDefault(Settings.EMPTY);
        String atLimit = String.join(" or ", Collections.nCopies(maxOperands, "network.bytes_in"));
        assertTrue(tsdb.query("PROMQL index=test step=5m " + atLimit).resolved());

        String tooManyOperands = String.join(" or ", Collections.nCopies(maxOperands + 1, "network.bytes_in"));
        tsdb.error(
            "PROMQL index=test step=5m " + tooManyOperands,
            allOf(
                containsString("PromQL set operator [or] supports up to [" + maxOperands + "] operands, got [" + (maxOperands + 1) + "]"),
                containsString(
                    "exceeding the limit set by the [" + EsqlFlags.ESQL_MAX_BRANCH_COUNT_PER_MERGE.getKey() + "] cluster setting"
                )
            )
        );
    }

    public void testUnionBranchLimitHonorsPragma() {
        int cap = 2;
        TestAnalyzer analyzer = analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .stripErrorPrefix(true)
            .unmappedResolution(UnmappedResolution.NULLIFY)
            .configuration(
                configuration(new QueryPragmas(Settings.builder().put(QueryPragmas.MAX_BRANCH_COUNT_PER_MERGE.getKey(), cap).build()))
            );
        String atLimit = String.join(" or ", Collections.nCopies(cap, "network.bytes_in"));
        assertTrue(analyzer.query("PROMQL index=test step=5m " + atLimit).resolved());

        String tooManyOperands = String.join(" or ", Collections.nCopies(cap + 1, "network.bytes_in"));
        analyzer.error(
            "PROMQL index=test step=5m " + tooManyOperands,
            allOf(
                containsString("PromQL set operator [or] supports up to [" + cap + "] operands, got [" + (cap + 1) + "]"),
                containsString("[max_branch_count_per_merge] query pragma")
            )
        );
    }

    /** Two equal {@code or}s of the chain are two nodes, and both count toward the operand limit. */
    public void testUnionBranchLimitCountsEqualUnions() {
        int cap = 3;
        TestAnalyzer analyzer = analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .stripErrorPrefix(true)
            .unmappedResolution(UnmappedResolution.NULLIFY)
            .configuration(
                configuration(new QueryPragmas(Settings.builder().put(QueryPragmas.MAX_BRANCH_COUNT_PER_MERGE.getKey(), cap).build()))
            );
        analyzer.error(
            "PROMQL index=test step=5m (network.bytes_in or network.connections) or (network.bytes_in or network.connections)",
            containsString("PromQL set operator [or] supports up to [" + cap + "] operands, got [4]")
        );
    }

    public void testNestedUnionOperandCopiesLimit() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        // An or below the top level reads its left operand twice, so each or nested on its left doubles the copies.
        int cap = 4;
        TestAnalyzer analyzer = analyzerWithBranchLimit(cap);
        String twoLevels = "(network.bytes_in or network.connections) or network.bytes_in";
        assertTrue(analyzer.query("PROMQL index=test step=5m sum(" + twoLevels + ")").resolved());
        // Nested on the right, an or adds no copies of the left operand of the one above it.
        assertTrue(analyzer.query("PROMQL index=test step=5m sum(network.bytes_in or (" + twoLevels + "))").resolved());
        analyzer.error(
            "PROMQL index=test step=5m sum((" + twoLevels + ") or network.connections)",
            allOf(
                containsString("PromQL set operator [or] reads an operand up to [" + cap + "] times, got [8]"),
                containsString("[max_branch_count_per_merge] query pragma")
            )
        );
        // The top-level chain is one union, which reads each operand once.
        assertTrue(analyzer.query("PROMQL index=test step=5m " + twoLevels + " or network.connections").resolved());
        // An or below a function is no part of the chain, even where it equals ors of the chain: it reads its operands again.
        String threeLevels = "(" + twoLevels + ") or network.connections";
        analyzerWithBranchLimit(5).error(
            "PROMQL index=test step=5m " + threeLevels + " or abs(" + threeLevels + ")",
            containsString("PromQL set operator [or] reads an operand up to [5] times, got [8]")
        );
    }

    private TestAnalyzer analyzerWithBranchLimit(int limit) {
        return analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .stripErrorPrefix(true)
            .unmappedResolution(UnmappedResolution.NULLIFY)
            .minimumTransportVersion(TransportVersion.current())
            .configuration(
                configuration(new QueryPragmas(Settings.builder().put(QueryPragmas.MAX_BRANCH_COUNT_PER_MERGE.getKey(), limit).build()))
            );
    }

    public void testPromqlInstantQuery() {
        assertNotNull(tsdb.query("PROMQL index=test time=\"2025-10-31T00:00:00Z\" (avg(foo))"));
    }

    public void testPromqlMissingBucketParameters() {
        tsdb.error(
            "PROMQL index=test avg(foo)",
            containsString("unable to create a bucket; provide either [step] or all of [start], [end], and [buckets]")
        );
    }

    public void testPromqlBucketsWithoutRange() {
        tsdb.error(
            "PROMQL index=test buckets=10 avg(foo)",
            containsString("unable to create a bucket; provide either [step] or all of [start], [end], and [buckets]")
        );
    }

    public void testPromqlBucketsWithTimestampBoundsFromContext() {
        var now = Instant.now();
        var bounds = new TimestampBounds(now.minus(1, ChronoUnit.HOURS), now);
        var plan = analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .timestampBounds(bounds)
            .query("PROMQL index=test buckets=10 avg(network.bytes_in)");
        assertTrue("Plan should be resolved after timestamp bounds injection", plan.resolved());
    }

    public void testQueryOnEmptyIndexReturnsEmptyLocalRelation() {
        // When the index pattern resolves to zero concrete indices (e.g. the data stream hasn't been created yet),
        // the PROMQL command should be short-circuited to a Limit(0) -> LocalRelation rather than leaving
        // series attributes unresolved, which would cause a VerificationException.
        var plan = analyzer().addEmptyIndex().query("PROMQL index=empty_index step=5m test_metric");
        var localRelations = plan.collect(LocalRelation.class);
        assertThat(localRelations, hasSize(1));
        assertThat(localRelations.get(0).supplier(), equalTo(EmptyLocalSupplier.EMPTY));
    }

    public void testQueryOnEmptyIndexWithGroupingReturnsEmptyLocalRelation() {
        // A `by` clause would normally add dimension columns to the PROMQL output. With an empty index
        // those columns are absent from the short-circuited LocalRelation, but should not cause errors.
        var plan = analyzer().addEmptyIndex().query("PROMQL index=empty_index step=5m avg(test_metric) by (job)");
        var localRelations = plan.collect(LocalRelation.class);
        assertThat(localRelations, hasSize(1));
        assertThat(localRelations.get(0).supplier(), equalTo(EmptyLocalSupplier.EMPTY));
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

    public void testSourcelessQueryOnEmptyIndexDoesNotShortCircuitToEmptyLocalRelation() {
        var plan = analyzer().addEmptyIndex().query("PROMQL index=empty_index time=\"2025-01-01T00:00:00Z\" result=(time())");
        int emptyLocalRelations = 0;
        for (LocalRelation localRelation : plan.collect(LocalRelation.class)) {
            if (localRelation.supplier() == EmptyLocalSupplier.EMPTY) {
                emptyLocalRelations++;
            }
        }
        assertThat(emptyLocalRelations, equalTo(0));
        assertThat(plan.collect(Row.class), hasSize(1));
    }

    public void testAbsentMetricWithSimilarNameReturnsEmptyResult() {
        // Prometheus returns empty results for non-existent metrics, not errors.
        // It uses the load_unmapped="nullify" functionality to do that.
        // There was a bug in this mechanism where it would throw an exception if the metric name was similar enough to an existing field,
        // due to a "did you mean" message being left in the plan after resolution.
        // This test ensures that the fix for that bug is working correctly.
        var plan = tsdb.query("PROMQL index=test step=5m network.bites_in");
        assertTrue("Plan should be resolved even when the metric is absent", plan.resolved());
    }

    public void testSimilarFieldInNonPromqlQueryFailsWithDidYouMean() {
        // Showcases the did you mean message for non PROMQL queries.
        tsdb.unmappedResolution(UnmappedResolution.DEFAULT)
            .error(
                "FROM test | WHERE network.bites_in > 0",
                allOf(containsString("Unknown column [network.bites_in], did you mean any of ["), containsString("network.bytes_in"))
            );
    }

    // PROMQL collapses to an aggregate, so a field after the pipe isn't nullified.
    public void testNullifyMissingFieldOutsidePromqlFails() {
        tsdb.error(
            "PROMQL index=test step=5m v=(sum(network.bytes_in)) | EVAL x = does_not_exist",
            containsString("Unknown column [does_not_exist]")
        );
    }

    // A mapped field collapsed by PROMQL is just as unreferenceable after the pipe, so nullify treats missing no worse.
    public void testMappedFieldOutsidePromqlFailsUnderNullify() {
        tsdb.error(
            "PROMQL index=test step=5m v=(sum(network.bytes_in)) | EVAL x = network.bytes_in",
            containsString("Unknown column [network.bytes_in]")
        );
    }

    // Same failure in default mode, so nullify changes nothing.
    public void testMissingFieldOutsidePromqlFailsInDefaultMode() {
        tsdb.unmappedResolution(UnmappedResolution.DEFAULT)
            .error(
                "PROMQL index=test step=5m v=(sum(network.bytes_in)) | EVAL x = does_not_exist",
                containsString("Unknown column [does_not_exist]")
            );
    }

    // nullify doesn't affect PROMQL's own handling of fields inside the command.
    public void testNullifyMissingFieldInsidePromqlResolves() {
        assertTrue(tsdb.query("PROMQL index=test step=5m sum(does_not_exist)").resolved());
    }

    public void testCounterMetricWithUnsupportedFunction() {
        // network.bytes_in is a counter metric; avg_over_time auto-wraps counters with to_gauge()
        var plan = tsdb.query("PROMQL index=test step=5m avg_over_time(network.bytes_in[5m])");
        assertTrue("avg_over_time() on a counter should be valid (implicit to_gauge wrap)", plan.resolved());
    }

    public void testCounterMetricWithAcrossSeriesAggregateIsValid() {
        // sum(counter) works because the implicit LastOverTime on the InstantSelector
        // converts the counter type to its numeric base type before the aggregate sees it
        var plan = tsdb.query("PROMQL index=test step=5m sum(network.bytes_in)");
        assertTrue("sum() on a counter should be valid (implicit last_over_time converts the type)", plan.resolved());
    }

    public void testCounterMetricWithValueTransformationIsValid() {
        // ceil(counter) works for the same reason — implicit LastOverTime on InstantSelector
        var plan = tsdb.query("PROMQL index=test step=5m ceil(network.bytes_in)");
        assertTrue("ceil() on a counter should be valid (implicit last_over_time converts the type)", plan.resolved());
    }

    public void testCounterMetricWithRateIsValid() {
        // rate() accepts counter metrics - this should succeed
        var plan = tsdb.query("PROMQL index=test step=5m rate(network.bytes_in[5m])");
        assertTrue("rate() on a counter should be valid", plan.resolved());
    }

    public void testCounterMetricWithSumOfRateIsValid() {
        // sum(rate(...)) is the standard pattern for counter metrics
        var plan = tsdb.query("PROMQL index=test step=5m sum(rate(network.bytes_in[5m]))");
        assertTrue("sum(rate()) on a counter should be valid", plan.resolved());
    }

    public void testGaugeMetricWithCounterOnlyFunction() {
        // network.connections is a gauge; rate() auto-wraps plain numerics with to_counter()
        var plan = tsdb.query("PROMQL index=test step=5m rate(network.connections[5m])");
        assertTrue("rate() on a plain numeric gauge should be valid (implicit to_counter wrap)", plan.resolved());
    }

    public void testRateOnNonNumericField() {
        // host is a keyword dimension field, not a numeric metric - should get a clear 4xx-style error
        tsdb.error(
            "PROMQL index=test step=5m rate(host[5m])",
            containsString(
                "argument of [rate(host[5m])] must be [counter_double or counter_integer or counter_long or double or integer or long], "
                    + "found value [host] type [keyword]"
            )
        );
    }

    public void testRateOnHistogramField() {
        tsdb.error(
            "PROMQL index=test step=5m histogram_count(rate(request_duration[5m]))",
            ParsingException.class,
            containsString("rate() is not supported yet on native histograms; if possible, use increase() instead")
        );
    }

    public void testHistogramCountOnCounter() {
        tsdb.error(
            "PROMQL index=test step=5m histogram_count(network.bytes_in)",
            containsString("must be [exponential_histogram or tdigest]")
        );
    }

    public void testHistogramSumOnCounter() {
        tsdb.error(
            "PROMQL index=test step=5m histogram_sum(network.bytes_in)",
            containsString("must be [exponential_histogram or tdigest]")
        );
    }

    public void testHistogramAvgOnCounter() {
        tsdb.error(
            "PROMQL index=test step=5m histogram_avg(network.bytes_in)",
            containsString("must be [exponential_histogram or tdigest]")
        );
    }

    public void testAggregationOnNonNumericField() {
        // metricset is a keyword dimension field, not a numeric metric
        tsdb.error(
            "PROMQL index=test step=5m sum(metricset)",
            containsString(
                "1:27: argument of [sum(metricset)] must be [aggregate_metric_double, exponential_histogram, tdigest "
                    + "or numeric except unsigned_long or counter types], found value [metricset] type [keyword]"
            )
        );
    }

    public void testNoMetricNameMatcherNotSupported() {
        tsdb.error(
            "PROMQL index=test step=5m {foo=\"bar\"}",
            containsString("__name__ label selector is required at this time [{foo=\"bar\"}]")
        );
    }

    public void testVectorMatchingRequiresInstantVectors() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        // Mirrors Prometheus: on/ignoring describe how two labelsets match, and a scalar operand has no labelset.
        tsdb.error(
            "PROMQL index=test step=5m foo / on(bar) 1",
            ParsingException.class,
            containsString("Vector matching only allowed between instant vectors")
        );
    }

    public void testNonScalarComparison() {
        for (String comparison : List.of("foo > bar", "100 < foo", "foo > time()")) {
            mixedTsdb.error(
                "PROMQL index=test step=5m " + comparison,
                containsString("comparison operators with non-literal right-hand side are not supported at this time")
            );
        }
    }

    /**
     * An unmatched operator computes its two source-backed operands in one shared aggregation, so both must be aggregated alike:
     * both per series, or both one level across series. Each other pairing is rejected with a message naming its shape.
     */
    public void testUnmatchedOperandsMustAggregateAlike() {
        String query = "PROMQL index=test step=5m ";
        for (String rejected : List.of(
            "sum(network.bytes_in) / network.connections",
            "network.connections * max by (host) (network.bytes_in)",
            "stddev(network.bytes_in) + network.connections"
        )) {
            mixedTsdb.error(
                query + rejected,
                containsString("binary operations between an aggregated and a raw vector are not supported at this time")
            );
        }
        for (String rejected : List.of(
            "scalar(sum(network.bytes_in)) * network.connections",
            "network.connections / scalar(network.bytes_in)",
            "network.connections * (scalar(network.bytes_in) + 1)",
            "sum by (host) (network.bytes_in) * scalar(max(network.connections))",
            "sum by (value) (label_replace(network.bytes_in, \"value\", \"$1\", \"host\", \"(.*)\")) "
                + "* scalar(max(network.connections))"
        )) {
            mixedTsdb.error(
                query + rejected,
                containsString("binary operations between scalar() of a vector and a vector with labels are not supported at this time")
            );
        }
        for (String rejected : List.of(
            "topk(1, network.bytes_in) / topk(1, network.connections)",
            "bottomk(1, network.bytes_in) / bottomk(1, network.connections)",
            "limitk(1, network.bytes_in) / limitk(1, network.connections)",
            "limit_ratio(0.5, network.bytes_in) / network.connections",
            "topk(2, network.bytes_in) * network.connections",
            "sum by (host) (network.bytes_in) / topk(2, network.connections)"
        )) {
            mixedTsdb.error(
                query + rejected,
                containsString("binary operations over topk, bottomk, limitk or limit_ratio are not supported at this time")
            );
        }
        for (String rejected : List.of(
            "bottomk(2, bottomk(1, network.bytes_in)) * network.connections",
            "sum(network.bytes_in) / stdvar(topk(5, network.connections))",
            "sum(limit_ratio(0.5, network.bytes_in)) / sum(network.connections)",
            "sum(network.bytes_in) / scalar(sum(network.connections))"
        )) {
            mixedTsdb.error(query + rejected, containsString("binary expressions with nested aggregations are not supported at this time"));
        }
        for (String accepted : List.of(
            "network.bytes_in / network.connections",
            "sum(network.bytes_in) / sum(network.connections)",
            "sum by (host) (network.bytes_in) / sum by (host) (network.connections)",
            "sum(network.bytes_in) * scalar(network.connections)",
            "scalar(network.bytes_in) * scalar(network.connections)",
            "scalar(sum(network.bytes_in)) * 2",
            "topk(1, network.bytes_in) * 2",
            "abs(topk(1, network.bytes_in))"
        )) {
            assertNotNull(accepted, tsdb.query(query + accepted));
        }
    }

    /** A vector-matched operator computes each operand on its own, so a reduction in one operand is accepted. */
    public void testMatchedOperandsMayUseReduction() {
        assumeTrue("PromQL vector matching is required", EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled());
        assertNotNull(
            tsdb.query("PROMQL index=test step=5m sum by (host) (network.bytes_in) / on(host) topk(1, sum by (host) (network.connections))")
        );
    }

    /**
     * A histogram function regroups by every label but {@code le}. A reduction or a {@code without} over raw series leaves those
     * labels packed in one {@code _timeseries} column, so the regrouping cannot be expressed.
     */
    public void testHistogramOverReductionOrWithoutIsRejected() {
        for (String function : List.of("histogram_quantile(0.9, ", "histogram_fraction(0, 0.2, ")) {
            for (String buckets : List.of(
                "topk(3, network.bytes_in)",
                "bottomk(3, network.bytes_in)",
                "limitk(3, network.bytes_in)",
                "limit_ratio(0.5, network.bytes_in)",
                "sum without (host) (network.bytes_in)"
            )) {
                mixedTsdb.error(
                    "PROMQL index=test step=5m " + function + buckets + ")",
                    containsString(
                        "over topk, bottomk, limitk, limit_ratio or a WITHOUT aggregate is not supported at this time "
                            + "unless the input is first aggregated with BY"
                    )
                );
            }
        }
    }

    /** Over a {@code by} aggregate the labels are named columns, so a histogram function can regroup the buckets. */
    public void testHistogramOverReductionOrWithoutOfByAggregateIsAccepted() {
        TestAnalyzer classicHistograms = analyzer().addIndex("prom_hist", "mapping-promql-classic-histogram.json", IndexMode.TIME_SERIES);
        for (String function : List.of("histogram_quantile(0.9, ", "histogram_fraction(0, 0.2, ")) {
            for (String buckets : List.of(
                "topk(5, sum by (job, le) (request_duration_seconds_bucket))",
                "bottomk(5, sum by (job, le) (request_duration_seconds_bucket))",
                "limitk(5, sum by (job, le) (request_duration_seconds_bucket))",
                "limit_ratio(0.5, sum by (job, le) (request_duration_seconds_bucket))",
                "sum without (instance) (sum by (job, le, instance) (request_duration_seconds_bucket))"
            )) {
                String query = "PROMQL index=prom_hist step=5m " + function + buckets + ")";
                assertNotNull(query, classicHistograms.query(query));
            }
        }
    }

    /** A native histogram aggregated with {@code without} is rejected like classic buckets are. */
    public void testNativeHistogramOverWithoutIsRejected() {
        // Only where a node does not know the label container functions.
        TestAnalyzer nativeHistograms = analyzer().addIndex("exp_histo", "exp_histo_sample-mappings.json", IndexMode.TIME_SERIES)
            .stripErrorPrefix(true)
            .minimumTransportVersion(TransportVersionUtils.getPreviousVersion(AbstractTimeSeriesMetadataFunction.ENABLE_TSMETADATA_FN));
        for (String rejected : List.of(
            "histogram_quantile(0.5, sum without (instance) (responseTime))",
            "histogram_fraction(0, 0.2, sum without (instance) (responseTime))"
        )) {
            nativeHistograms.error(
                "PROMQL index=exp_histo step=5m " + rejected,
                containsString("over topk, bottomk, limitk, limit_ratio or a WITHOUT aggregate is not supported at this time")
            );
        }
    }

    public void testNestedComparisons() {
        mixedTsdb.error(
            "PROMQL index=test step=5m avg(foo > 5)",
            containsString("comparison operators are only supported at the top-level at this time")
        );
    }

    public void testUnknownFunction() {
        tsdb.error(
            "PROMQL index=test step=5m result=(non_existent_function(network.bytes_in))",
            containsString("Unknown PromQL function [non_existent_function]")
        );
    }

    public void testNonLiteralQuantileParameter() {
        // quantile() requires a literal scalar for φ; time() is a scalar but not a literal
        tsdb.error(
            "PROMQL index=test step=5m quantile(time(), network.connections)",
            containsString("expected literal parameter in call to function [quantile]")
        );
    }

    public void testScalarComparisonRequiresBool() {
        // time() returns a scalar; comparing two scalars without the bool modifier is invalid
        tsdb.error("PROMQL index=test step=5m time() > 1", containsString("Comparisons [>] between scalars must use the BOOL modifier"));
    }

    public void testUnaryNegationOfRangeVector() {
        // -(foo[5m]) is invalid: the negation expands to 0 - foo[5m] which has a range vector operand
        tsdb.error(
            "PROMQL index=test step=5m sum(-network.bytes_in[5m])",
            containsString("binary expression must contain only scalar and instant vector types")
        );
    }

    public void testInstantVectorExpected() {
        // avg expects an instant vector, but a range selector produces a range vector
        tsdb.error(
            "PROMQL index=test step=5m avg(network.bytes_in[5m])",
            containsString("expected type instant_vector in call to function [avg], got range_vector")
        );
    }

    public void testSortRejectsRangeVector() {
        tsdb.error(
            "PROMQL index=test step=5m sort(network.bytes_in[5m])",
            containsString("expected type instant_vector in call to function [sort], got range_vector")
        );
    }

    public void testSortDescRejectsRangeVector() {
        tsdb.error(
            "PROMQL index=test step=5m sort_desc(network.bytes_in[5m])",
            containsString("expected type instant_vector in call to function [sort_desc], got range_vector")
        );
    }

    /** Where a node does not know the label container functions a sort stays at the top level, as before them. */
    public void testSortRejectedBelowValueTransformation() {
        mixedTsdb.error(
            "PROMQL index=test step=5m abs(sort(network.bytes_in))",
            containsString("[sort] is only supported at the top-level at this time")
        );
    }

    public void testSortDescRejectedBelowAggregate() {
        mixedTsdb.error(
            "PROMQL index=test step=5m sum(sort_desc(network.bytes_in))",
            containsString("[sort_desc] is only supported at the top-level at this time")
        );
    }

    public void testSortRejectedBelowReduction() {
        mixedTsdb.error(
            "PROMQL index=test step=5m topk(1, sort(network.bytes_in))",
            containsString("[sort] is only supported at the top-level at this time")
        );
    }

    /** Below the top level a sort passes its input through, as in Prometheus. */
    public void testSortBelowTopLevelResolves() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        TestAnalyzer analyzer = analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .unmappedResolution(UnmappedResolution.NULLIFY)
            .minimumTransportVersion(TransportVersion.current());
        for (String query : List.of("abs(sort(network.bytes_in))", "sum(sort_desc(network.bytes_in))", "topk(1, sort(network.bytes_in))")) {
            assertTrue(query, analyzer.query("PROMQL index=test time=\"2025-10-31T00:00:00Z\" " + query).resolved());
        }
    }

    /**
     * Only an index that stores the metric name as a dimension holds {@code __name__} in its time series metadata. Elsewhere, a match
     * on it would pair the series of different metrics, so a match or a {@code group_x} naming it is rejected.
     */
    public void testVectorMatchingOnMetricNameRejected() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        TestAnalyzer analyzer = analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .stripErrorPrefix(true)
            .unmappedResolution(UnmappedResolution.NULLIFY)
            .minimumTransportVersion(TransportVersion.current());
        for (String query : List.of(
            "network.bytes_in / on(__name__) network.bytes_out",
            "network.bytes_in / on(pod, __name__) group_left network.bytes_out",
            "network.bytes_in / on(pod) group_left(__name__) network.bytes_out",
            "network.bytes_in / on(pod) group_right(__name__) network.bytes_out"
        )) {
            analyzer.error(
                "PROMQL index=test step=5m (" + query + ")",
                containsString("vector matching on [__name__] is not supported [" + query + "]")
            );
        }
        assertTrue(analyzer.query("PROMQL index=test step=5m (network.bytes_in / ignoring(__name__) network.bytes_out)").resolved());
        // Without a passthrough root labels.__name__ is a label of its own, not the metric name.
        assertTrue(analyzer.query("PROMQL index=test step=5m (network.bytes_in / on(labels.__name__) network.bytes_out)").resolved());
    }

    /** The {@code on} and {@code group_x} labels surface as output columns, so they must not name a built-in output column. */
    public void testVectorMatchingLabelCollidesWithBuiltInColumn() {
        for (String query : List.of(
            "PROMQL index=test step=5m network.bytes_in + on(step) network.bytes_out",
            "PROMQL index=test step=5m network.bytes_in + on(labels.step) network.bytes_out",
            "PROMQL index=test step=5m network.bytes_in + on(pod) group_left(step) network.bytes_out",
            "PROMQL index=test step=5m network.bytes_in + on(pod) group_right(step) network.bytes_out"
        )) {
            tsdb.error(query, containsString("label [step] collides with the built-in [step] output column"));
        }
        tsdb.error(
            "PROMQL index=test step=5m result=(network.bytes_in + on(result) network.bytes_out)",
            containsString("label [result] collides with the built-in [result] output column")
        );
    }

    /** Below a passthrough root the metric name may also be written by its path. */
    public void testVectorMatchingOnMetricNamePathRejected() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        Map<String, EsField> labels = Map.of("__name__", dimension("__name__"), "pod", dimension("pod"));
        Map<String, EsField> mapping = new HashMap<>(labels);
        mapping.put("@timestamp", DateEsField.dateEsField("@timestamp", Map.of(), true, EsField.TimeSeriesFieldType.NONE));
        mapping.put("labels", new EsField("labels", DataType.OBJECT, labels, false, false, EsField.TimeSeriesFieldType.NONE, true));
        mapping.put(
            "metrics.requests",
            new EsField("metrics.requests", DataType.DOUBLE, Map.of(), true, EsField.TimeSeriesFieldType.METRIC)
        );
        EsIndex index = new EsIndex("test", mapping, Map.of("test", new IndexProperties(IndexMode.TIME_SERIES, 0)), Map.of(), Map.of());
        TestAnalyzer analyzer = analyzer().addIndex(index)
            .stripErrorPrefix(true)
            .unmappedResolution(UnmappedResolution.NULLIFY)
            .minimumTransportVersion(TransportVersion.current());
        for (String query : List.of(
            "metrics.requests / on(labels.__name__) metrics.requests",
            "metrics.requests / on(pod) group_left(labels.__name__) metrics.requests"
        )) {
            analyzer.error(
                "PROMQL index=test step=5m (" + query + ")",
                containsString("vector matching on [__name__] is not supported [" + query + "]")
            );
        }
    }

    private static EsField dimension(String name) {
        return new KeywordEsField(name, Map.of(), true, 0, false, false, EsField.TimeSeriesFieldType.DIMENSION);
    }

    /** Without the time series metadata functions a match on {@code __name__} is verified as any other match. */
    public void testVectorMatchingOnMetricNameWithoutTimeSeriesMetadata() {
        mixedTsdb.error(
            "PROMQL index=test step=5m (network.bytes_in / on(pod, __name__) network.bytes_out)",
            containsString("vector matching requires operands with concrete label sets")
        );
    }

    public void testSortAtTopLevelWrappingAnotherFunctionResolves() {
        assertTrue(tsdb.query("PROMQL index=test time=\"2025-10-31T00:00:00Z\" sort(abs(network.bytes_in))").resolved());
    }

    public void testSortByLabelRejectedBelowValueTransformation() {
        tsdb.error(
            "PROMQL index=test step=5m abs(sort_by_label(network.bytes_in, \"pod\"))",
            containsString("[sort_by_label] is only supported at the top-level at this time")
        );
    }

    public void testSortByLabelDescRejectedBelowValueTransformation() {
        tsdb.error(
            "PROMQL index=test step=5m abs(sort_by_label_desc(network.bytes_in, \"pod\"))",
            containsString("[sort_by_label_desc] is only supported at the top-level at this time")
        );
    }

    /** Like Prometheus, an empty label name is accepted: it is equal on every series, so it is dropped from the sort labels. */
    public void testSortByLabelSkipsEmptyLabelName() {
        assertSortLabels("sort_by_label(network.bytes_in, \"pod\", \"\")", List.of("pod"));
        assertSortLabels("sort_by_label_desc(network.bytes_in, \"\", \"pod\")", List.of("pod"));
    }

    public void testSortByLabelWithOnlyEmptyLabelNameResolves() {
        assertSortLabels("sort_by_label(network.bytes_in, \"\")", List.of());
        assertTrue(tsdb.query("PROMQL index=test time=\"2025-10-31T00:00:00Z\" sort_by_label(network.bytes_in, \"\")").resolved());
    }

    private void assertSortLabels(String promql, List<String> expected) {
        PromqlCommand command = resolvePromqlWithoutTranslation("PROMQL index=test time=\"2025-10-31T00:00:00Z\" " + promql).collect(
            PromqlCommand.class
        ).getFirst();
        SortByLabelFunction sort = command.promqlPlan().collect(SortByLabelFunction.class).getFirst();
        assertEquals(expected, sort.sortLabels().stream().map(Attribute::name).toList());
    }

    public void testInstantVectorExpectedWithGrouping() {
        tsdb.error(
            "PROMQL index=test step=5m avg by (pod) (network.bytes_in[5m])",
            containsString("expected type instant_vector in call to function [avg], got range_vector")
        );
    }

    public void testRangeVectorExpectedRejectsNonSelectorInstantVectors() {
        // rate() requires a range vector; avg() returns an instant vector, so rate(avg(...)) is invalid
        tsdb.error(
            "PROMQL index=test step=5m rate(avg(network.bytes_in))",
            containsString("expected type range_vector in call to function [rate], got instant_vector")
        );
    }

    public void testLabelReplaceWrongArity() {
        tsdb.error(
            "PROMQL index=test step=5m sum by (dst) (label_replace(network.bytes_in, \"dst\", \"x\", \"host\"))",
            ParsingException.class,
            containsString("Invalid number of parameters for function [label_replace], required [5], found [4]")
        );
    }

    public void testLabelJoinTooFewArguments() {
        tsdb.error(
            "PROMQL index=test step=5m sum by (dst) (label_join(network.bytes_in, \"dst\"))",
            ParsingException.class,
            containsString("Invalid number of parameters for function [label_join], required [3], found [2]")
        );
    }

    public void testLabelReplaceRangeVectorChildRejected() {
        tsdb.error(
            "PROMQL index=test step=5m sum by (dst) (label_replace(network.bytes_in[5m], \"dst\", \"x\", \"host\", \".*\"))",
            containsString("expected type instant_vector in call to function [label_replace], got range_vector")
        );
    }

    public void testLabelReplaceMalformedRegexRejected() {
        tsdb.error(
            "PROMQL index=test step=5m sum by (dst) (label_replace(network.bytes_in, \"dst\", \"x\", \"host\", \"(\"))",
            containsString("invalid regular expression [(] in call to function [label_replace]")
        );
    }

    public void testLabelReplaceInvalidDestinationLabelRejected() {
        // Label-name validation mirrors Prometheus's UTF-8 scheme, under which the only invalid name is the empty string.
        tsdb.error(
            "PROMQL index=test step=5m sum by (dst) (label_replace(network.bytes_in, \"\", \"x\", \"host\", \".*\"))",
            containsString("invalid destination label name [] in call to function [label_replace]")
        );
    }

    public void testLabelJoinInvalidDestinationLabelRejected() {
        tsdb.error(
            "PROMQL index=test step=5m sum by (dst) (label_join(network.bytes_in, \"\", \"-\", \"host\"))",
            containsString("invalid destination label name [] in call to function [label_join]")
        );
    }

    public void testLabelReplaceGroupingRejected() {
        // label_replace is not an aggregation, so a by(...) grouping clause is invalid PromQL and must be rejected rather
        // than silently dropped (mirroring the guard that rejects grouping on other non-aggregation functions).
        tsdb.error(
            "PROMQL index=test step=5m label_replace by (host) (network.bytes_in, \"dst\", \"x\", \"host\", \".*\")",
            containsString("[by] clause not allowed on non-aggregation function [label_replace]")
        );
    }

    public void testLabelJoinGroupingRejected() {
        tsdb.error(
            "PROMQL index=test step=5m label_join without (host) (network.bytes_in, \"dst\", \"-\", \"host\")",
            containsString("[without] clause not allowed on non-aggregation function [label_join]")
        );
    }

    public void testLabelReplaceOverwritingNameResolves() {
        // A destination of __name__ overwrites the metric name as a derived column; the enclosing by(__name__) binds to the
        // derived destination (which shadows the stored __name__), so the query resolves.
        assertTrue(
            tsdb.query(
                "PROMQL index=test step=5m sum by (__name__) (label_replace(network.bytes_in, \"__name__\", \"renamed\", \"host\", \".*\"))"
            ).resolved()
        );
    }

    public void testLabelReplaceOverwritingExistingDimensionResolves() {
        // host is a stored dimension; the derived host destination shadows it in the resolution scope, so by(host) binds to
        // the derived destination unambiguously (rather than colliding with the stored host) and the query resolves.
        assertTrue(
            tsdb.query(
                "PROMQL index=test step=5m sum by (host) (label_replace(network.bytes_in, \"host\", \"$1\", \"metricset\", \"(.+)\"))"
            ).resolved()
        );
    }

    public void testLabelJoinOverwritingExistingDimensionResolves() {
        // label_join into a stored dimension resolves the same way: the derived destination shadows the stored label.
        assertTrue(
            tsdb.query("PROMQL index=test step=5m sum by (host) (label_join(network.bytes_in, \"host\", \"-\", \"host\", \"metricset\"))")
                .resolved()
        );
    }

    public void testLabelReplaceBareCallRejected() {
        // A relabel must be consumed by an enclosing by(...) aggregation; a bare (non-aggregated) call is rejected because
        // the derived label is materialized as a column rather than written into the series-identity blob.
        mixedTsdb.error(
            "PROMQL index=test step=5m label_replace(network.bytes_in, \"dst\", \"$1\", \"host\", \"(.+)\")",
            containsString(
                "[label_replace] is only supported inside a `by(...)` aggregation or over the result of one or of [absent], "
                    + "but was used as a top-level expression over raw (non-aggregated) series"
            )
        );
    }

    public void testLabelReplaceUnderWithoutRejected() {
        mixedTsdb.error(
            "PROMQL index=test step=5m sum without (dst) (label_replace(network.bytes_in, \"dst\", \"$1\", \"host\", \"(.+)\"))",
            containsString("[label_replace] is only supported inside a `by(...)` aggregation, but was used with a `without(...)` grouping")
        );
    }

    public void testLabelReplaceAsBinaryOperandRejected() {
        mixedTsdb.error(
            "PROMQL index=test step=5m label_replace(network.bytes_in, \"dst\", \"$1\", \"host\", \"(.+)\") + network.connections",
            containsString(
                "[label_replace] is only supported inside a `by(...)` aggregation, but was used as an operand of a binary operator"
            )
        );
    }

    public void testLabelReplaceUnderGroupAllAggregateRejected() {
        // A group-all aggregation (no by/without) collapses all series, so there is no by(dst) to bind the derived label.
        mixedTsdb.error(
            "PROMQL index=test step=5m sum (label_replace(network.bytes_in, \"dst\", \"$1\", \"host\", \"(.+)\"))",
            containsString("[label_replace] is only supported inside a `by(...)` aggregation, but was used without a `by(...)` grouping")
        );
    }

    public void testLabelReplaceUnderReductionRejected() {
        // A topk/bottomk reduction consumes the series identity directly rather than through a by(dst) grouping.
        mixedTsdb.error(
            "PROMQL index=test step=5m topk(3, label_replace(network.bytes_in, \"dst\", \"$1\", \"host\", \"(.+)\"))",
            containsString(
                "[label_replace] is only supported inside a `by(...)` aggregation or over the result of one or of [absent], "
                    + "but was used under [topk] over raw (non-aggregated) series"
            )
        );
    }

    public void testLabelReplaceOverNonByAggregateRejectedWithSpecificReason() {
        // The input is aggregated, but not by a `by(...)`: the message names what the relabel actually sits on instead of
        // calling it non-aggregated.
        mixedTsdb.error(
            "PROMQL index=test step=5m label_replace(sum (network.bytes_in), \"dst\", \"$1\", \"host\", \"(.+)\")",
            containsString("but was used as a top-level expression over an aggregation without a `by(...)` grouping")
        );
        mixedTsdb.error(
            "PROMQL index=test step=5m label_replace(sum without (host) (network.bytes_in), \"dst\", \"$1\", \"host\", \"(.+)\")",
            containsString("but was used as a top-level expression over a `without(...)` aggregation")
        );
        mixedTsdb.error(
            "PROMQL index=test step=5m label_replace(topk(3, sum by (host) (network.bytes_in)), \"dst\", \"$1\", \"host\", \"(.+)\")",
            containsString("but was used as a top-level expression over [topk]")
        );
        mixedTsdb.error(
            "PROMQL index=test step=5m label_replace(sum by (host) (network.bytes_in) * 2, \"dst\", \"$1\", \"host\", \"(.+)\")",
            containsString("but was used as a top-level expression over a binary operator")
        );
        mixedTsdb.error(
            "PROMQL index=test step=5m "
                + "bottomk(2, label_replace(sum by (host) (network.bytes_in) * 2, \"dst\", \"$1\", \"host\", \"(.+)\"))",
            containsString("but was used under [bottomk] over a binary operator")
        );
    }

    public void testLabelReplaceUnderByGroupingResolves() {
        // The supported shape: a derived destination label consumed by an enclosing by(...) aggregation (here a new label).
        assertTrue(
            tsdb.query("PROMQL index=test step=5m sum by (dst) (label_replace(network.bytes_in, \"dst\", \"$1\", \"host\", \"(.+)\"))")
                .resolved()
        );
    }

    public void testLabelJoinUnderByGroupingResolves() {
        assertTrue(
            tsdb.query("PROMQL index=test step=5m sum by (dst) (label_join(network.bytes_in, \"dst\", \"-\", \"host\", \"metricset\"))")
                .resolved()
        );
    }

    public void testLabelReplaceAddingNewLabelOverAggregatedVectorResolves() {
        // The enclosed aggregation has already reduced identity to the concrete label `host`, and `dst` is a new label
        // derived from it, so the relabeled identity only refines the aggregate's and no two series can collapse.
        assertTrue(
            tsdb.query("PROMQL index=test step=5m label_replace(sum by (host) (network.bytes_in), \"dst\", \"$1\", \"host\", \"(.+)\")")
                .resolved()
        );
    }

    public void testLabelJoinAddingNewLabelOverAggregatedVectorResolves() {
        assertTrue(
            tsdb.query("PROMQL index=test step=5m label_join(sum by (host) (network.bytes_in), \"dst\", \"-\", \"host\")").resolved()
        );
    }

    public void testLabelReplaceAddingNewLabelUnderReductionResolves() {
        // topk preserves identity, which is fine when the relabel only refines the aggregate's concrete label set.
        assertTrue(
            tsdb.query(
                "PROMQL index=test step=5m topk(3, label_replace(sum by (host) (network.bytes_in), \"dst\", \"$1\", \"host\", \"(.+)\"))"
            ).resolved()
        );
    }

    public void testLabelReplaceAddingNewLabelUnderLimitReductionsResolves() {
        // limitk and limit_ratio are across-series reductions like topk and keep the identity of the series they select.
        for (String query : List.of(
            "PROMQL index=test step=5m limitk(3, label_replace(sum by (host) (network.bytes_in), \"dst\", \"$1\", \"host\", \"(.+)\"))",
            "PROMQL index=test step=5m limit_ratio(0.5, label_join(sum by (host) (network.bytes_in), \"dst\", \"-\", \"host\"))"
        )) {
            assertTrue(query, tsdb.query(query).resolved());
        }
    }

    public void testLabelJoinOverBinaryOperatorRejected() {
        // A binary operator's output does not materialize the relabel's source labels as readable columns, so the
        // derivation would silently see them as absent and join empty strings instead of the matched label values.
        mixedTsdb.error(
            "PROMQL index=test step=5m "
                + "label_join(sum by (host) (network.bytes_in) / sum by (host) (network.bytes_in), \"dst\", \"-\", \"host\")",
            containsString(
                "[label_join] is only supported inside a `by(...)` aggregation or over the result of one or of [absent], "
                    + "but was used as a top-level expression over a binary operator"
            )
        );
    }

    public void testLabelReplaceOverwritingAggregatedIdentityLabelRejected() {
        // Overwriting a label that is part of the aggregate's identity can map two distinct series onto one label set,
        // which needs Prometheus' duplicate-label-set handling and stays rejected.
        mixedTsdb.error(
            "PROMQL index=test step=5m label_replace(sum by (host) (network.bytes_in), \"host\", \"$1\", \"host\", \"(.+)\")",
            containsString(
                "[label_replace] used as a top-level expression over a `by(...)` aggregation must add a new label, "
                    + "but destination [host] overwrites a label of the aggregation"
            )
        );
        mixedTsdb.error(
            "PROMQL index=test step=5m topk(3, label_join(sum by (host) (network.bytes_in), \"host\", \"-\", \"host\"))",
            containsString(
                "[label_join] used under [topk] over a `by(...)` aggregation must add a new label, "
                    + "but destination [host] overwrites a label of the aggregation"
            )
        );
    }

    public void testRelabelOverAggregatePrefixedDestinationComparedByLabelName() {
        // The analyzer and the translation treat a `labels.`-prefixed name as the same label as its bare form, so the
        // verifier must too: `labels.host` over `sum by (host)` overwrites `host` (and would otherwise silently replace the
        // grouping column), and `labels.step` collides with the built-in step column. A relabel overwrites a label only
        // where every node knows the time series metadata functions.
        mixedTsdb.error(
            "PROMQL index=test step=5m label_replace(sum by (host) (network.bytes_in), \"labels.host\", \"$1\", \"host\", \"(.+)\")",
            containsString("but destination [host] overwrites a label of the aggregation")
        );
        mixedTsdb.error(
            "PROMQL index=test step=5m topk(3, label_join(sum by (host) (network.bytes_in), \"labels.host\", \"-\", \"host\"))",
            containsString("but destination [host] overwrites a label of the aggregation")
        );
        tsdb.error(
            "PROMQL index=test step=5m label_replace(sum by (host) (network.bytes_in), \"labels.step\", \"$1\", \"host\", \"(.+)\")",
            containsString("label [step] collides with the built-in [step] output column")
        );
        tsdb.error(
            "PROMQL index=test step=5m result=(label_join(sum by (host) (network.bytes_in), \"labels.result\", \"-\", \"host\"))",
            containsString("label [result] collides with the built-in [result] output column")
        );
        tsdb.error(
            "PROMQL index=test step=5m sum by (labels.step) (network.bytes_in)",
            containsString("label [step] collides with the built-in [step] output column")
        );
        // A prefixed name that is genuinely new is still fine.
        assertTrue(
            tsdb.query(
                "PROMQL index=test step=5m label_replace(sum by (host) (network.bytes_in), \"labels.dst\", \"$1\", \"host\", \"(.+)\")"
            ).resolved()
        );
    }

    public void testRelabelPrefixedDestinationCollidingWithBuiltInColumnRejectedOverTimeSeriesMetadata() {
        // A relabel may sit anywhere once every node knows the time series metadata functions, but a `labels.`-prefixed
        // destination still names the label of its bare form, which must not collide with a built-in output column.
        tsdb.minimumTransportVersion(TransportVersion.current());
        tsdb.error(
            "PROMQL index=test step=5m label_replace(sum by (host) (network.bytes_in), \"labels.step\", \"$1\", \"host\", \"(.+)\")",
            containsString("label [step] collides with the built-in [step] output column")
        );
        tsdb.error(
            "PROMQL index=test step=5m result=(label_join(sum by (host) (network.bytes_in), \"labels.result\", \"-\", \"host\"))",
            containsString("label [result] collides with the built-in [result] output column")
        );
    }

    public void testRelabelDestinationCollidingWithReservedColumnRejectedOverTimeSeriesMetadata() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        // The relabeled table holds its destination as a column beside the time series metadata and the keys derived from it, so
        // a destination of one of those names is rejected wherever the relabel sits, under a `by(...)` too.
        tsdb.minimumTransportVersion(TransportVersion.current());
        for (String query : List.of(
            "PROMQL index=test step=5m label_replace(network.bytes_in, \"_timeseries\", \"$1\", \"host\", \"(.+)\")",
            "PROMQL index=test step=5m label_replace(sum without (host) (network.bytes_in), \"_timeseries\", \"x\", \"\", \"\")",
            "PROMQL index=test step=5m sum by (host) (label_replace(network.bytes_in, \"labels._timeseries\", \"x\", \"\", \"\"))"
        )) {
            tsdb.error(
                query,
                containsString("label [_timeseries] in call to function [label_replace] collides with a reserved column [_timeseries] [")
            );
        }
        tsdb.error(
            "PROMQL index=test step=5m topk without (host) (1, label_join(network.bytes_in, \"$prom_sig\", \"-\", \"host\"))",
            containsString("label [$prom_sig] in call to function [label_join] collides with a reserved column")
        );
        // The tag of a merge branch and the timestamp field the command reads are columns of that kind too.
        tsdb.error(
            "PROMQL index=test step=5m label_replace(network.bytes_in, \"_branch\", \"$1\", \"host\", \"(.+)\") or network.bytes_in",
            containsString("label [_branch] in call to function [label_replace] collides with a reserved column")
        );
        tsdb.error(
            "PROMQL index=test step=5m label_replace(network.bytes_in, \"@timestamp\", \"$1\", \"host\", \"(.+)\")",
            containsString("label [@timestamp] in call to function [label_replace] collides with a reserved column")
        );
    }

    public void testRelabelPrefixedDestinationNamingHeldLabelRejectedOverTimeSeriesMetadata() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        // A `labels.`-prefixed destination names the label of its bare form. Where that label is one the operand holds, a
        // relabel that reaches the output would show it under the written name, so the query has to name the label itself.
        tsdb.minimumTransportVersion(TransportVersion.current());
        for (String query : List.of(
            "PROMQL index=test step=5m label_replace(network.bytes_in, \"labels.host\", \"h-$1\", \"host\", \"(.+)\")",
            "PROMQL index=test step=5m label_replace(sum by (host) (network.bytes_in), \"labels.host\", \"h-$1\", \"host\", \"(.+)\")",
            "PROMQL index=test step=5m abs(label_join(sum without (pod) (network.bytes_in), \"labels.host\", \"-\", \"host\"))"
        )) {
            tsdb.error(query, containsString("destination [labels.host] in call to function ["));
            tsdb.error(query, containsString("] names the label [host] of its operand, write it as [host]"));
        }
        // A label a relabel below a without() wrote is one the operand holds in its time series metadata, though no output lists it.
        tsdb.error(
            "PROMQL index=test step=5m label_replace(sum without (pod) "
                + "(label_replace(network.bytes_in, \"dst\", \"$1\", \"host\", \"(.+)\")),"
                + " \"labels.dst\", \"x\", \"\", \"\")",
            containsString("destination [labels.dst] in call to function [label_replace] names the label [dst] of its operand")
        );
        // A `by(...)` grouping on the label would group on the relabeled one, where Prometheus groups on the label the series
        // held and drops the prefixed one. A grouping on other labels drops Prometheus' prefixed label, so the relabel changes
        // nothing and is left out. A prefixed name no label has is a new label.
        tsdb.error(
            "PROMQL index=test step=5m sum by (host) (label_replace(network.bytes_in, \"labels.host\", \"h-$1\", \"host\", \"(.+)\"))",
            containsString("destination [labels.host] in call to function [label_replace] names the label [host] of its operand")
        );
        for (String value : List.of("h-$1", "same")) {
            LogicalPlan plan = tsdb.query(
                "PROMQL index=test step=5m sum by (cluster) "
                    + "(label_replace(network.bytes_in, \"labels.host\", \""
                    + value
                    + "\", \"host\", \"(.+)\"))"
            );
            assertTrue(plan.resolved());
        }
        assertTrue(
            tsdb.query("PROMQL index=test step=5m label_replace(network.bytes_in, \"labels.dst\", \"$1\", \"host\", \"(.+)\")").resolved()
        );
    }

    public void testRelabelPassthroughDestinationNamingHeldLabelOverTimeSeriesMetadata() {
        assumeTrue("PromQL label container functions are required", EsqlCapabilities.Cap.PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled());
        // Below the passthrough object attributes the series hold cpu, so a destination attributes.cpu names it, as labels.cpu
        // does where labels is the object, while Prometheus writes a label of its own: rejected where it would show.
        TestAnalyzer otel = analyzer().addIndex(passthroughOtelIndex());
        otel.minimumTransportVersion(TransportVersion.current());
        String relabel = "label_replace(metrics.system.cpu.time, \"attributes.cpu\", \"same\", \"cpu\", \".*\")";
        for (String query : List.of(relabel, "sum by (cpu) (" + relabel + ")", "sum by (attributes.cpu) (" + relabel + ")")) {
            otel.error(
                "PROMQL index=otel-metrics step=1h " + query,
                containsString("destination [attributes.cpu] in call to function [label_replace] names the label [cpu] of its operand")
            );
        }
        // A by(...) that leaves cpu out drops Prometheus' attributes.cpu, so the relabel is left out.
        assertTrue(otel.query("PROMQL index=otel-metrics step=1h sum by (state) (" + relabel + ")").resolved());
        // A name below no passthrough object of the source is a label of its own.
        assertTrue(
            otel.query(
                "PROMQL index=otel-metrics step=1h "
                    + "label_replace(metrics.system.cpu.time, \"resource.attributes.cpu\", \"same\", \"cpu\", \".*\")"
            ).resolved()
        );
    }

    /** An OTel index whose attributes are a passthrough object, as the OTel mappings declare it: {@code cpu} below it. */
    private static EsIndex passthroughOtelIndex() {
        var attributes = new LinkedHashMap<String, EsField>();
        for (String label : List.of("cpu", "state")) {
            attributes.put(label, new KeywordEsField(label, Map.of(), true, 0, false, false, EsField.TimeSeriesFieldType.DIMENSION));
        }
        var metrics = new LinkedHashMap<String, EsField>();
        metrics.put("system.cpu.time", new EsField("system.cpu.time", DataType.DOUBLE, Map.of(), true, EsField.TimeSeriesFieldType.METRIC));
        var mapping = new LinkedHashMap<String, EsField>();
        mapping.put("@timestamp", DateEsField.dateEsField("@timestamp", Map.of(), true, EsField.TimeSeriesFieldType.NONE));
        mapping.put(
            "attributes",
            new EsField("attributes", DataType.OBJECT, attributes, false, false, EsField.TimeSeriesFieldType.NONE, true)
        );
        mapping.put("metrics", new EsField("metrics", DataType.OBJECT, metrics, false, EsField.TimeSeriesFieldType.NONE));
        return new EsIndex(
            "otel-metrics",
            mapping,
            Map.of("otel-metrics", new IndexProperties(IndexMode.TIME_SERIES, 0)),
            Map.of(),
            Map.of()
        );
    }

    public void testRelabelOverAggregateCollidingWithStepColumnRejected() {
        // Over an aggregate the derived label becomes an output column of its own, so it must not reuse the name of the
        // built-in step column, which would surface as a duplicate output attribute in the optimizer.
        for (String query : List.of(
            "PROMQL index=test step=5m label_replace(sum by (host) (network.bytes_in), \"step\", \"$1\", \"host\", \"(.+)\")",
            "PROMQL index=test step=5m label_join(sum by (host) (network.bytes_in), \"step\", \"-\", \"host\")",
            "PROMQL index=test step=5m topk(3, label_replace(sum by (host) (network.bytes_in), \"step\", \"$1\", \"host\", \"(.+)\"))"
        )) {
            tsdb.error(query, containsString("label [step] collides with the built-in [step] output column"));
        }
    }

    public void testRelabelOverAggregateCollidingWithValueColumnRejected() {
        // Same for the value column, whose name is whatever the user chose (or `value` for the Prometheus API).
        for (String query : List.of(
            "PROMQL index=test step=5m result=(label_replace(sum by (host) (network.bytes_in), \"result\", \"$1\", \"host\", \"(.+)\"))",
            "PROMQL index=test step=5m result=(topk(3, label_join(sum by (host) (network.bytes_in), \"result\", \"-\", \"host\")))"
        )) {
            tsdb.error(query, containsString("label [result] collides with the built-in [result] output column"));
        }
    }

    public void testGroupingCollidingWithValueColumnRejected() {
        // A `by(...)` or reduction grouping named like the value column collides the same way the built-in step column
        // already did. Before this check, grouping on a stored dimension named like the value column (`host` here) made
        // it past verification and failed in the optimizer with a duplicate output attribute; a grouping on a label that
        // does not exist in the index (`result`) only "worked" because the grouping was silently dropped.
        for (String query : List.of(
            "PROMQL index=test step=5m host=(sum by (host) (network.bytes_in))",
            "PROMQL index=test step=5m host=(topk by (host) (3, network.bytes_in))",
            "PROMQL index=test step=5m host=(sum by (host) (label_replace(network.bytes_in, \"host\", \"$1\", \"metricset\", \"(.+)\")))"
        )) {
            tsdb.error(query, containsString("label [host] collides with the built-in [host] output column"));
        }
        for (String query : List.of(
            "PROMQL index=test step=5m result=(sum by (result) (network.bytes_in))",
            "PROMQL index=test step=5m result=(sum by (result) (label_replace(network.bytes_in, \"result\", \"$1\", \"host\", \"(.+)\")))"
        )) {
            tsdb.error(query, containsString("label [result] collides with the built-in [result] output column"));
        }
    }

    public void testRelabelUnderByGroupingMayUseBuiltInColumnName() {
        // Under an enclosing `by(...)` that does not group on it, the derived label is dropped and never reaches the
        // output, so a built-in column name as destination is harmless there, with the time series metadata functions or without.
        String query = "PROMQL index=test step=5m sum by (host) (label_replace(network.bytes_in, \"step\", \"$1\", \"host\", \"(.+)\"))";
        assertTrue(mixedTsdb.query(query).resolved());
        assertTrue(tsdb.minimumTransportVersion(TransportVersion.current()).query(query).resolved());
    }

    public void testLabelReplaceDottedDestinationResolves() {
        // OpenTelemetry-style dimension names contain dots (for example `service.name`). Prometheus validates the
        // label_replace destination with the permissive UTF-8 scheme and accepts such names, and the ES|QL pipeline
        // handles dotted names throughout - the grammar's label-name token allows dots, `by(...)` binds to them, and a
        // derived column may be named with dots - so a dotted destination consumed by an enclosing by(...) must resolve.
        assertTrue(
            tsdb.query(
                "PROMQL index=test step=5m sum by (service.name) "
                    + "(label_replace(network.bytes_in, \"service.name\", \"$1\", \"host\", \"(.+)\"))"
            ).resolved()
        );
    }

    public void testLabelJoinDottedSourceAndDestinationResolves() {
        // label_join validates every source label name in addition to the destination. Both must accept dotted
        // (OpenTelemetry-style) names, matching Prometheus; a dotted source that is absent simply contributes the empty
        // string. Here `service.name` is a dotted destination and `k8s.pod.name` a dotted source.
        assertTrue(
            tsdb.query(
                "PROMQL index=test step=5m sum by (service.name) "
                    + "(label_join(network.bytes_in, \"service.name\", \"-\", \"host\", \"k8s.pod.name\"))"
            ).resolved()
        );
    }

    public void testNestedRelabelsSameDestinationResolves() {
        // Two relabels deriving the same destination label is valid PromQL: the outer/last relabel wins. Today this fails
        // with a confusing internal "ambiguous reference" error because every relabel destination is flattened into one
        // global resolution scope (Analyzer#resolvePromql), so the enclosing by(dst) matches two same-named attributes.
        // The same happens when two relabels in separate `or` (union) branches share a destination. It should resolve.
        assertTrue(
            tsdb.query(
                "PROMQL index=test step=5m sum by (dst) "
                    + "(label_replace(label_replace(network.bytes_in, \"dst\", \"$1\", \"host\", \"(.+)\"), "
                    + "\"dst\", \"$1\", \"metricset\", \"(.+)\"))"
            ).resolved()
        );
    }

    public void testGroupingBelowRelabelBindsToStoredLabelNotDerived() {
        // A label_replace overwriting the stored `host` dimension, with an inner `sum by (host, metricset)` BELOW the relabel.
        // The inner grouping operates on the vector before relabeling, so its `host` must bind to the stored dimension - not to
        // the derived destination the relabel mints above it. Today the analyzer resolves the whole PromQL plan against one flat
        // scope in which the derived destination shadows the stored label everywhere, so the inner grouping wrongly binds to the
        // derived destination. Translation later re-links it to the stored column by name, masking this at execution, so the
        // defect is only observable on the resolved-but-not-yet-translated plan - which is what this test inspects.
        LogicalPlan resolved = resolvePromqlWithoutTranslation(
            "PROMQL index=test step=5m sum by (host) "
                + "(label_replace(sum by (host, metricset) (network.bytes_in), \"host\", \"h-$1\", \"metricset\", \"(.+)\"))"
        );
        PromqlCommand command = resolved.collect(PromqlCommand.class).getFirst();
        MetadataManipulationFunction relabel = command.promqlPlan().collect(MetadataManipulationFunction.class).getFirst();
        AcrossSeriesAggregate innerGrouping = (AcrossSeriesAggregate) relabel.child();
        Attribute innerHost = innerGrouping.groupings().stream().filter(g -> g.name().equals("host")).findFirst().orElseThrow();
        // The stored dimension is a FieldAttribute; the derived destination is a ReferenceAttribute. A grouping below the relabel
        // must bind to the stored label, and so must not share the derived destination's id.
        assertThat(innerHost, instanceOf(FieldAttribute.class));
        assertThat(innerHost.id(), not(equalTo(relabel.destination().id())));
    }

    public void testLabelJoinInvalidSourceLabelNameRejected() {
        // label_join validates every source label name in addition to the destination, mirroring Prometheus. Under the
        // UTF-8 scheme the only invalid name is the empty string, so an empty source must be rejected at analysis time.
        tsdb.error(
            "PROMQL index=test step=5m sum by (dst) (label_join(network.bytes_in, \"dst\", \"-\", \"\"))",
            containsString("invalid source label name [] in call to function [label_join]")
        );
    }

    public void testCountValuesLabelMustBeStringLiteral() {
        tsdb.error(
            "PROMQL index=test step=5m count_values(5, network.connections)",
            containsString("expected a string literal as the label name in call to function [count_values], got [5]")
        );
    }

    public void testCountValuesInvalidLabelName() {
        tsdb.error(
            "PROMQL index=test step=5m count_values(\"\", network.connections)",
            containsString("invalid label name [] in call to function [count_values]")
        );
    }

    public void testCountValuesWithoutNotSupported() {
        tsdb.error(
            "PROMQL index=test step=5m count_values without (host) (\"v\", network.connections)",
            containsString("function [count_values] is not yet supported with [WITHOUT]")
        );
    }

    public void testCountValuesOnHistogramNotSupported() {
        tsdb.error(
            "PROMQL index=test step=5m count_values(\"v\", request_duration)",
            ParsingException.class,
            containsString("count_values function is not yet supported on native histograms")
        );
    }

    // An absent metric is an empty result, as for sum, so count_values over it must not need its type to translate.
    public void testNullifyMissingFieldInCountValuesResolves() {
        assertTrue(tsdb.query("PROMQL index=test step=5m count_values(\"v\", does_not_exist)").resolved());
    }

    public void testCountValuesLabelCollidesWithBuiltInColumn() {
        tsdb.error(
            "PROMQL index=test step=5m value=(count_values(\"value\", network.connections))",
            containsString("label [value] collides with the built-in [value] output column")
        );
    }

    public void testCountValuesTimeseriesLabelRejected() {
        tsdb.error(
            "PROMQL index=test step=5m count_values(\"_timeseries\", network.connections)",
            containsString("label [_timeseries] in call to function [count_values] collides with a reserved column")
        );
    }

    /**
     * A {@code count_values} operand is translated on its own and then joined. Without the time series metadata functions the
     * join needs concrete label sets on both sides, so an operand that is neither scalar nor labelled concretely cannot be
     * joined.
     */
    public void testCountValuesWithRawOperandNotSupported() {
        for (String query : List.of(
            "count_values(\"v\", vector(1)) / network.connections",
            "network.connections / count_values(\"v\", vector(1))",
            "abs(count_values(\"v\", vector(1))) / rate(network.bytes_in[5m])"
        )) {
            mixedTsdb.error(
                "PROMQL index=test step=5m " + query,
                containsString("binary operations between an aggregated and a raw vector are not supported at this time")
            );
        }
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

    public void testRelabelOverCountValuesMustAddNewLabel() {
        // With the time series metadata functions a relabel may overwrite a label; a node without them keeps the rule.
        mixedTsdb.error(
            "PROMQL index=test step=5m label_replace(count_values(\"v\", network.connections), \"v\", \"$1\", \"v\", \"(.*)\")",
            containsString(
                "[label_replace] used as a top-level expression over [count_values] must add a new label, "
                    + "but destination [v] overwrites a label of the aggregation"
            )
        );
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

    public void testRelabelOverRawSeriesUnderAbsentRejected() {
        // With the time series metadata functions a relabel sits anywhere; a node without them keeps the placement rule.
        mixedTsdb.error(
            ABSENT_RANGE + "absent(label_replace(network.bytes_in, \"dst\", \"$1\", \"host\", \"(.+)\"))",
            containsString(
                "[label_replace] is only supported inside a `by(...)` aggregation or over the result of one or of [absent], "
                    + "but was used under [absent] over raw (non-aggregated) series"
            )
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

    public void testOrWithAbsentOverNonKeywordLabelRejected() {
        analyzer().addIndex("test", "promql-long-dimension-mappings.json", IndexMode.TIME_SERIES)
            .stripErrorPrefix(true)
            .error(
                ABSENT_RANGE + "sum by (shard) (load) or absent(load{shard=\"7\"})",
                containsString("Column [shard] has conflicting data types in subqueries: [long, keyword]")
            );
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
}
