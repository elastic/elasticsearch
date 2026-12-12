/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.parser.promql;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.expression.promql.subquery.Subquery;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.parser.PromqlParser;
import org.elasticsearch.xpack.esql.parser.QueryParams;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesCollapse;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.promql.AcrossSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plan.logical.promql.UnresolvedPromqlFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinaryArithmetic;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinaryComparison;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinarySet;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorMatch;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.InstantSelector;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LabelMatcher;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LiteralSelector;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.RangeSelector;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramAsConstant;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramAsPattern;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramsAsConstant;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class PromqlParserTests extends ESTestCase {

    public void testNoParenthesis() {
        Stream.of(
            parse("PROMQL index=test step=5m avg(foo)"),
            parse("PROMQL index=test step=5m avg by (host) (foo)"),
            parse("PROMQL index=test step=5m avg by (pod) (avg_over_time(network.bytes_in{pod=~\"host-0|host-1|host-2\"}[1h]))")
        ).map(PromqlCommand::step).forEach(step -> {
            assertThat(step.value(), equalTo(Duration.ofMinutes(5)));
        });
    }

    public void testSpaceBetweenAssignParams() {
        Stream.of(
            parse("PROMQL index=test step=5m (avg(foo))"),
            parse("PROMQL index=test step= 5m (avg(foo))"),
            parse("PROMQL index=test step =5m (avg(foo))"),
            parse("PROMQL index=test step = 5m (avg(foo))")
        ).map(PromqlCommand::step).forEach(step -> {
            assertThat(step.value(), equalTo(Duration.ofMinutes(5)));
        });
    }

    public void testValidRangeQuery() {
        PromqlCommand promql = parse("PROMQL index=test start=\"2025-10-31T00:00:00Z\" end=\"2025-10-31T01:00:00Z\" step=1m (avg(foo))");
        assertThat(promql.start().value(), equalTo(Instant.parse("2025-10-31T00:00:00Z").toEpochMilli()));
        assertThat(promql.end().value(), equalTo(Instant.parse("2025-10-31T01:00:00Z").toEpochMilli()));
        assertThat(promql.step().value(), equalTo(Duration.ofMinutes(1)));
        assertThat(promql.scrapeInterval().value(), equalTo(Duration.ofMinutes(1)));
        assertThat(promql.isRangeQuery(), equalTo(true));
        assertThat(promql.isInstantQuery(), equalTo(false));
    }

    public void testValidRangeQueryParams() {
        PromqlCommand promql = EsqlTestUtils.as(
            TEST_PARSER.parseQuery(
                "PROMQL index=test start=?_tstart end=?_tend step=?_step (avg(foo))",
                new QueryParams(
                    List.of(
                        paramAsConstant("_tstart", "2025-10-31T00:00:00Z"),
                        paramAsConstant("_tend", "2025-10-31T01:00:00Z"),
                        paramAsConstant("_step", "1m")
                    )
                )
            ),
            PromqlCommand.class
        );
        assertThat(promql.start().value(), equalTo(Instant.parse("2025-10-31T00:00:00Z").toEpochMilli()));
        assertThat(promql.end().value(), equalTo(Instant.parse("2025-10-31T01:00:00Z").toEpochMilli()));
        assertThat(promql.step().value(), equalTo(Duration.ofMinutes(1)));
        assertThat(promql.scrapeInterval().value(), equalTo(Duration.ofMinutes(1)));
        assertThat(promql.isRangeQuery(), equalTo(true));
        assertThat(promql.isInstantQuery(), equalTo(false));
    }

    public void testValidRangeQueryOnlyStep() {
        PromqlCommand promql = parse("PROMQL index=test `step`=\"1\" (avg(foo))");
        assertThat(promql.start().value(), nullValue());
        assertThat(promql.end().value(), nullValue());
        assertThat(promql.step().value(), equalTo(Duration.ofSeconds(1)));
        assertThat(promql.scrapeInterval().value(), equalTo(Duration.ofMinutes(1)));
        assertThat(promql.isRangeQuery(), equalTo(true));
        assertThat(promql.isInstantQuery(), equalTo(false));
    }

    public void testValidInstantQuery() {
        PromqlCommand promql = parse("PROMQL index=test time=\"2025-10-31T00:00:00Z\" (avg(foo))");
        assertThat(promql.start().value(), equalTo(Instant.parse("2025-10-31T00:00:00Z").toEpochMilli()));
        assertThat(promql.end().value(), equalTo(Instant.parse("2025-10-31T00:00:00Z").toEpochMilli()));
        assertThat(promql.step().value(), nullValue());
        assertThat(promql.scrapeInterval().value(), equalTo(Duration.ofMinutes(1)));
        assertThat(promql.isInstantQuery(), equalTo(true));
        assertThat(promql.isRangeQuery(), equalTo(false));
    }

    public void testValidRangeQueryWithScrapeInterval() {
        PromqlCommand promql = parse("PROMQL index=test step=10s scrape_interval=45s (avg(foo))");
        assertThat(promql.step().value(), equalTo(Duration.ofSeconds(10)));
        assertThat(promql.scrapeInterval().value(), equalTo(Duration.ofSeconds(45)));
    }

    public void testValidRangeQueryInvalidQuotedIdentifierValue() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test step=`1m` (avg(foo))"));
        assertThat(e.getMessage(), containsString("1:24: Parameter value [`1m`] must not be a quoted identifier"));
    }

    public void testParamValueRemoteClusterPatternRejected() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL step=foo:bar (avg(foo))"));
        assertThat(e.getMessage(), containsString("Invalid parameter value [foo:bar]"));
    }

    public void testParamValueSelectorPatternRejected() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL step=foo::bar (avg(foo))"));
        assertThat(e.getMessage(), containsString("Invalid parameter value [foo::bar]"));
    }

    public void testParamValueUnknownParamRejected() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL step=?_unknown (avg(foo))", new QueryParams(List.of()))
        );
        assertThat(e.getMessage(), containsString("No value found for parameter [?_unknown]"));
    }

    public void testMissingParams() {
        Stream.of(
            parse("PROMQL foo / bar"),
            parse("PROMQL avg(foo)"),
            parse("PROMQL foo{host=\"host-1\"}"),
            parse("PROMQL avg by (host) (foo)"),
            parse("PROMQL avg by (pod) (avg_over_time(network.bytes_in{pod=~\"host-0|host-1|host-2\"}[1h]))")
        ).forEach(cmd -> {
            assertThat(cmd.start().value(), nullValue());
            assertThat(cmd.end().value(), nullValue());
            assertThat(cmd.step().value(), nullValue());
            assertThat(cmd.buckets().value(), equalTo(100));
        });
    }

    public void testZeroStep() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test step=0 (avg(foo))"));
        assertThat(e.getMessage(), containsString("Invalid value [0] for parameter [step], expected a positive duration"));
    }

    public void testNegativeStep() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test step=\"-1\" (avg(foo))"));
        assertThat(e.getMessage(), containsString("Invalid value [-1] for parameter [step], expected a positive duration"));
    }

    public void testZeroScrapeInterval() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test step=1m scrape_interval=0 (avg(foo))"));
        assertThat(e.getMessage(), containsString("Invalid value [0] for parameter [scrape_interval], expected a positive duration"));
    }

    public void testNegativeScrapeInterval() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> parse("PROMQL index=test step=1m scrape_interval=\"-1\" (avg(foo))")
        );
        assertThat(e.getMessage(), containsString("Invalid value [-1] for parameter [scrape_interval], expected a positive duration"));
    }

    public void testEndBeforeStart() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> parse("PROMQL index=test start=\"2025-10-31T01:00:00Z\" end=\"2025-10-31T00:00:00Z\" step=1m (avg(foo))")
        );
        assertThat(e.getMessage(), containsString("1:1: invalid parameter \"end\": end timestamp must not be before start time"));
    }

    public void testInstantAndRangeParams() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("""
            PROMQL index=test start="2025-10-31T00:00:00Z" end="2025-10-31T01:00:00Z" step=1m time="2025-10-31T00:00:00Z" (
                 avg(foo)
               )"""));
        assertThat(
            e.getMessage(),
            containsString("1:1: Specify either [time] for instant query or any of [step], [buckets], [start], [end]")
        );
    }

    public void testDuplicateParameter() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test step=1 step=2 (avg(foo))"));
        assertThat(e.getMessage(), containsString("[step] already specified"));
    }

    public void testUnknownParameter() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test stp=1 (avg(foo))"));
        assertThat(e.getMessage(), containsString("Unknown parameter [stp], did you mean [step]?"));
    }

    public void testUnknownParameterNoSuggestion() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test foo=1 (avg(foo))"));
        assertThat(e.getMessage(), containsString("Unknown parameter [foo]"));
    }

    public void testInvalidDateFormat() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> parse("PROMQL index=test start=\"not-a-date\" end=\"2025-10-31T01:00:00Z\" step=1m (avg(foo))")
        );
        assertThat(e.getMessage(), containsString("1:25: Invalid date format [not-a-date]"));
    }

    public void testOnlyStartSpecified() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> parse("PROMQL index=test start=\"2025-10-31T00:00:00Z\" step=1m (avg(foo))")
        );
        assertThat(
            e.getMessage(),
            containsString("Parameters [start] and [end] must either both be specified or both be omitted for a range query")
        );
    }

    public void testOnlyEndSpecified() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> parse("PROMQL index=test end=\"2025-10-31T01:00:00Z\" step=1m (avg(foo))")
        );
        assertThat(
            e.getMessage(),
            containsString("Parameters [start] and [end] must either both be specified or both be omitted for a range query")
        );
    }

    public void testRangeQueryMissingStepUsesDefaultBuckets() {
        PromqlCommand promql = parse("PROMQL index=test start=\"2025-10-31T00:00:00Z\" end=\"2025-10-31T01:00:00Z\" (avg(foo))");
        assertThat(promql.step().value(), nullValue());
        assertThat(promql.buckets().value(), equalTo(100));
        assertThat(promql.isRangeQuery(), equalTo(true));
    }

    public void testRangeQueryMissingStepWithBuckets() {
        PromqlCommand promql = parse("PROMQL index=test start=\"2025-10-31T00:00:00Z\" end=\"2025-10-31T01:00:00Z\" buckets=6 (avg(foo))");
        assertThat(promql.step().value(), nullValue());
        assertThat(promql.buckets().value(), equalTo(6));
        assertThat(promql.isRangeQuery(), equalTo(true));
    }

    public void testRangeQueryBucketsWithoutRangeBoundsWhenStepMissing() {
        PromqlCommand promql = parse("PROMQL index=test buckets=6 (avg(foo))");
        assertThat(promql.step().value(), nullValue());
        assertThat(promql.buckets().value(), equalTo(6));
        assertThat(promql.start().value(), nullValue());
        assertThat(promql.end().value(), nullValue());
    }

    public void testRangeQueryWithoutParams() {
        PromqlCommand promql = parse("PROMQL index=test avg(foo)");
        assertThat(promql.step().value(), nullValue());
        assertThat(promql.buckets().value(), equalTo(100));
        assertThat(promql.start().value(), nullValue());
        assertThat(promql.end().value(), nullValue());
    }

    public void testRangeQueryWithoutIndexUsesDefaultMetricsPattern() {
        PromqlCommand promql = parse("PROMQL step=5m avg(foo)");
        List<UnresolvedRelation> unresolvedRelations = promql.collect(UnresolvedRelation.class);
        assertThat(unresolvedRelations, hasSize(1));
        assertThat(unresolvedRelations.getFirst().indexPattern().indexPattern(), equalTo(PromqlCommand.DEFAULT_PROMQL_INDEX_PATTERN));
    }

    public void testRangeQueryBucketsRequiresPositiveInteger() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test buckets=0 (avg(foo))"));
        assertThat(e.getMessage(), containsString("Invalid value [0] for parameter [buckets], expected a positive integer"));
    }

    public void testRangeQueryBucketsRequiresNumericInteger() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test buckets=not-a-number (avg(foo))"));
        assertThat(e.getMessage(), containsString("Invalid value [not-a-number] for parameter [buckets], expected a positive integer"));
    }

    public void testRangeQueryStepAndBucketsMutuallyExclusive() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> parse("PROMQL index=test start=\"2025-10-31T00:00:00Z\" end=\"2025-10-31T01:00:00Z\" step=1m buckets=10 (avg(foo))")
        );
        assertThat(e.getMessage(), containsString("Parameters [step] and [buckets] are mutually exclusive for a range query"));
    }

    public void testParseMultipleIndices() {
        PromqlCommand promqlCommand = parse("PROMQL index=foo, bar step=5m (avg(foo))");
        List<UnresolvedRelation> unresolvedRelations = promqlCommand.collect(UnresolvedRelation.class);
        assertThat(unresolvedRelations, hasSize(1));
        assertThat(unresolvedRelations.getFirst().indexPattern().indexPattern(), equalTo("foo,bar"));
    }

    public void testParseRemoteIndices() {
        PromqlCommand promqlCommand = parse("PROMQL index=*:foo,foo step=5m (avg(foo))");
        List<UnresolvedRelation> unresolvedRelations = promqlCommand.collect(UnresolvedRelation.class);
        assertThat(unresolvedRelations, hasSize(1));
        assertThat(unresolvedRelations.getFirst().indexPattern().indexPattern(), equalTo("*:foo,foo"));
    }

    public void testNamedParameterInDuration() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery(
                "PROMQL index=test step=10m rate(http_requests_total[?_duration])",
                paramsAsConstant("_duration", "10m")
            ),
            PromqlCommand.class
        );
        assertThat(promql.step().value(), equalTo(Duration.ofMinutes(10)));
        List<RangeSelector> rangeSelectors = promql.promqlPlan().collect(RangeSelector.class);
        assertThat(rangeSelectors, hasSize(1));
        assertThat(rangeSelectors.getFirst().range().fold(null), equalTo(Duration.ofMinutes(10)));
    }

    public void testDurationParameterSubtraction() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery(
                "PROMQL index=test step=5m rate(foo[?_long - ?_short])",
                new QueryParams(List.of(paramAsConstant("_long", "10m"), paramAsConstant("_short", "5m")))
            ),
            PromqlCommand.class
        );
        List<RangeSelector> rangeSelectors = promql.promqlPlan().collect(RangeSelector.class);
        assertThat(rangeSelectors, hasSize(1));
        assertThat(rangeSelectors.getFirst().range().fold(null), equalTo(Duration.ofMinutes(5)));
    }

    public void testPositionalParameterInDuration() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=15m rate(http_requests_total[?1])", paramsAsConstant(null, "15m")),
            PromqlCommand.class
        );
        assertThat(promql.step().value(), equalTo(Duration.ofMinutes(15)));
        List<RangeSelector> rangeSelectors = promql.promqlPlan().collect(RangeSelector.class);
        assertThat(rangeSelectors, hasSize(1));
        assertThat(rangeSelectors.getFirst().range().fold(null), equalTo(Duration.ofMinutes(15)));
    }

    public void testSameParameterUsedMultipleTimes() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=?_step rate(foo[?_step]) + rate(bar[?_step])", paramsAsConstant("_step", "5m")),
            PromqlCommand.class
        );
        assertThat(promql.step().value(), equalTo(Duration.ofMinutes(5)));
        List<RangeSelector> rangeSelectors = promql.promqlPlan().collect(RangeSelector.class);
        assertThat(rangeSelectors, hasSize(2));
        for (RangeSelector rs : rangeSelectors) {
            assertThat(rs.range().fold(null), equalTo(Duration.ofMinutes(5)));
        }
    }

    public void testUnknownParameterInDurationError() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m rate(foo[?_unknown])", new QueryParams(List.of()))
        );
        assertThat(e.getMessage(), containsString("No value found for parameter [?_unknown]"));
    }

    public void testParameterWithInvalidDurationValue() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m rate(foo[?_bad])", paramsAsConstant("_bad", "not_a_duration"))
        );
        assertThat(e.getMessage(), containsString("Invalid time duration"));
    }

    public void testParameterWithListType() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m rate(foo[?_bad])", paramsAsConstant("_bad", List.of("1m", "5m")))
        );
        assertThat(e.getMessage(), containsString("Invalid time duration"));
    }

    public void testParameterWithInvalidType() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m rate(foo[?_bad])", paramsAsConstant("_bad", 42))
        );
        assertThat(e.getMessage(), containsString("Expected parameter [?_bad] to be of type string, but found [INTEGER]"));
    }

    /** A dashboard's time range, passed as its start and end timestamps, is a range: {@code [?_tend - ?_tstart]}. */
    public void testTimeRangeParametersInDuration() {
        Map<String, Duration> ranges = Map.of(
            "?_tend - ?_tstart",
            Duration.ofMinutes(90),
            "(?_tend - ?_tstart)",
            Duration.ofMinutes(90),
            "(?_tend) - (?_tstart)",
            Duration.ofMinutes(90),
            "((?_tend)) - ((?_tstart))",
            Duration.ofMinutes(90),
            "(?_tend - ?_tstart) / 2",
            Duration.ofMinutes(45),
            "?_tend - ?_tstart + 5m",
            Duration.ofMinutes(95)
        );
        for (Map.Entry<String, Duration> range : ranges.entrySet()) {
            PromqlCommand promql = as(
                TEST_PARSER.parseQuery("PROMQL index=test time=?_tend increase(foo[" + range.getKey() + "])", timeRangeParams()),
                PromqlCommand.class
            );
            List<RangeSelector> rangeSelectors = promql.promqlPlan().collect(RangeSelector.class);
            assertThat(rangeSelectors, hasSize(1));
            assertThat(range.getKey(), rangeSelectors.getFirst().range().fold(null), equalTo(range.getValue()));
        }
    }

    public void testTimeRangePositionalParametersInDuration() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery(
                "PROMQL index=test time=?2 increase(foo[?2 - ?1])",
                new QueryParams(
                    List.of(paramAsConstant(null, "2025-10-31T00:00:00.000Z"), paramAsConstant(null, "2025-10-31T01:30:00.000Z"))
                )
            ),
            PromqlCommand.class
        );
        List<RangeSelector> rangeSelectors = promql.promqlPlan().collect(RangeSelector.class);
        assertThat(rangeSelectors, hasSize(1));
        assertThat(rangeSelectors.getFirst().range().fold(null), equalTo(Duration.ofMinutes(90)));
    }

    public void testTimeRangeParametersWithZoneOffset() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery(
                "PROMQL index=test step=5m increase(foo[?_tend - ?_tstart])",
                new QueryParams(
                    List.of(paramAsConstant("_tstart", "2025-10-31T00:00:00Z"), paramAsConstant("_tend", "2025-10-31T02:30:00+01:00"))
                )
            ),
            PromqlCommand.class
        );
        List<RangeSelector> rangeSelectors = promql.promqlPlan().collect(RangeSelector.class);
        assertThat(rangeSelectors, hasSize(1));
        assertThat(rangeSelectors.getFirst().range().fold(null), equalTo(Duration.ofMinutes(90)));
    }

    public void testTimeRangeParametersInSubqueryRange() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test time=?_tend max_over_time(rate(foo[5m])[?_tend - ?_tstart:1m])", timeRangeParams()),
            PromqlCommand.class
        );
        List<Subquery> subqueries = promql.promqlPlan().collect(Subquery.class);
        assertThat(subqueries, hasSize(1));
        assertThat(subqueries.getFirst().range().fold(null), equalTo(Duration.ofMinutes(90)));
    }

    public void testTimeRangeParametersInOffset() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test time=?_tend foo offset (?_tend - ?_tstart)", timeRangeParams()),
            PromqlCommand.class
        );
        List<InstantSelector> selectors = promql.promqlPlan().collect(InstantSelector.class);
        assertThat(selectors, hasSize(1));
        assertThat(selectors.getFirst().evaluation().offset().fold(null), equalTo(Duration.ofMinutes(90)));
    }

    public void testTimeRangeParametersOutsideSubtractionError() {
        for (String query : List.of(
            "foo[?_tstart]",
            "foo offset ?_tstart",
            "foo @ ?_tstart",
            "foo[?_tend + ?_tstart]",
            "foo[?_tend * ?_tstart]",
            "foo[?_tend == ?_tstart]",
            "vector(?_tstart)",
            "-?_tstart",
            "max_over_time(foo[5m:?_tstart])"
        )) {
            ParsingException e = assertThrows(
                ParsingException.class,
                () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m " + query, timeRangeParams())
            );
            assertThat(query, e.getMessage(), containsString("] can only be subtracted from another timestamp, as in [?_tend - ?_tstart]"));
        }
    }

    public void testTimeRangeParameterSubtractedFromDurationError() {
        for (String range : List.of(
            "?_tend - 5m",
            "5m - ?_tstart",
            "?_tend - ?_tstart - ?_tstart",
            "?_tend - ?_tstart * 2",
            "?_tend * 2 - ?_tstart",
            "?_tend - on(job) ?_tstart"
        )) {
            ParsingException e = assertThrows(
                ParsingException.class,
                () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m foo[" + range + "]", timeRangeParams())
            );
            assertThat(range, e.getMessage(), containsString("A timestamp parameter can only be subtracted from another timestamp"));
        }
    }

    public void testTimeRangeParametersReversedError() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m foo[?_tstart - ?_tend]", timeRangeParams())
        );
        assertThat(e.getMessage(), containsString("Time range [?_tstart - ?_tend] must end after it starts"));
    }

    private static QueryParams timeRangeParams() {
        return new QueryParams(
            List.of(paramAsConstant("_tstart", "2025-10-31T00:00:00.000Z"), paramAsConstant("_tend", "2025-10-31T01:30:00.000Z"))
        );
    }

    public void testRangeVectorExpectedSupportsInstantSelector() {
        // rate() expects a range vector; an instant selector should be implicitly promoted at analysis time
        PromqlCommand promql = parse("PROMQL index=test step=5m rate(foo)");
        assertThat(promql.promqlPlan(), instanceOf(UnresolvedPromqlFunction.class));
        assertThat(((UnresolvedPromqlFunction) promql.promqlPlan()).functionName(), equalTo("rate"));
    }

    public void testCaseInsensitivityOperators() {
        var promql = parse("PROMQL index=test step=5m foo OR bar");
        assertThat(as(promql.promqlPlan(), VectorBinarySet.class).op(), equalTo(VectorBinarySet.SetOp.UNION));

        promql = parse("PROMQL index=test step=5m foo And bar");
        assertThat(as(promql.promqlPlan(), VectorBinarySet.class).op(), equalTo(VectorBinarySet.SetOp.INTERSECT));

        promql = parse("PROMQL index=test step=5m foo unless bar");
        assertThat(as(promql.promqlPlan(), VectorBinarySet.class).op(), equalTo(VectorBinarySet.SetOp.SUBTRACT));
    }

    public void testCaseInsensitivityAggregators() {
        // The parser lowercases function names in visitFunction; this verifies that behaviour directly.
        List.of("Sum", "Avg", "Count", "Min", "Max", "Stddev", "Stdvar").forEach(func -> {
            var promql = parse("promql index=test step=5m " + func.toUpperCase(Locale.ROOT) + "(foo)");
            String upper = as(promql.promqlPlan(), UnresolvedPromqlFunction.class).functionName();

            promql = parse("promql index=test step=5m " + func.toLowerCase(Locale.ROOT) + "(foo)");
            String lower = as(promql.promqlPlan(), UnresolvedPromqlFunction.class).functionName();

            promql = parse("promql index=test step=5m " + func + "(foo)");
            String camel = as(promql.promqlPlan(), UnresolvedPromqlFunction.class).functionName();

            assertThat(upper, equalTo(func.toLowerCase(Locale.ROOT)));
            assertThat(lower, equalTo(func.toLowerCase(Locale.ROOT)));
            assertThat(camel, equalTo(func.toLowerCase(Locale.ROOT)));
        });
    }

    /**
     * Prometheus: a duration in an expression is another spelling of a float literal, its number of seconds; a range or
     * offset written as a number (or arithmetic over one) is a duration again, truncated to the millisecond.
     */
    public void testDurationLiteralIsSeconds() {
        assertThat(as(parse("PROMQL index=test step=5m 1h30m").promqlPlan(), LiteralSelector.class).literal().value(), equalTo(5400.0));
        assertThat(as(parse("PROMQL index=test step=5m 1ms").promqlPlan(), LiteralSelector.class).literal().value(), equalTo(0.001));
        assertThat(as(parse("PROMQL index=test step=5m 2m + 30s").promqlPlan(), LiteralSelector.class).literal().value(), equalTo(150.0));
        assertThat(
            as(parse("PROMQL index=test step=5m foo[300]").promqlPlan(), RangeSelector.class).range().fold(null),
            equalTo(Duration.ofMinutes(5))
        );
        assertThat(
            as(parse("PROMQL index=test step=5m foo[5m * 2]").promqlPlan(), RangeSelector.class).range().fold(null),
            equalTo(Duration.ofMinutes(10))
        );
        assertThat(
            as(parse("PROMQL index=test step=5m foo[1.5]").promqlPlan(), RangeSelector.class).range().fold(null),
            equalTo(Duration.ofMillis(1500))
        );
        assertThat(
            as(parse("PROMQL index=test step=5m foo offset 90").promqlPlan(), InstantSelector.class).evaluation().offset().value(),
            equalTo(Duration.ofSeconds(90))
        );
        assertThat(
            as(parse("PROMQL index=test step=5m foo[1.0007]").promqlPlan(), RangeSelector.class).range().fold(null),
            equalTo(Duration.ofMillis(1000))
        );
        assertThat(
            as(parse("PROMQL index=test step=5m foo offset -1.0007").promqlPlan(), InstantSelector.class).evaluation().offset().value(),
            equalTo(Duration.ofMillis(-1000))
        );
        assertThat(
            as(parse("PROMQL index=test step=5m foo offset 0.0016").promqlPlan(), InstantSelector.class).evaluation().offset().value(),
            equalTo(Duration.ofMillis(1))
        );
        assertThat(
            as(parse("PROMQL index=test step=5m foo[0.0009]").promqlPlan(), RangeSelector.class).range().fold(null),
            equalTo(Duration.ofMillis(1))
        );
        assertWarnings("Line 1:31: duration [0.0009] is shorter than 1ms, using 1ms instead");
    }

    /** A zero offset is no offset, as in Prometheus; a range or a subquery resolution must still be longer than zero. */
    public void testZeroOffset() {
        for (String offset : List.of("0s", "0m", "0h", "-0s", "0", "(5m - 5m)")) {
            String query = "PROMQL index=test step=5m foo offset " + offset;
            assertThat(query, as(parse(query).promqlPlan(), InstantSelector.class).evaluation().offset().value(), equalTo(Duration.ZERO));
        }
        assertThat(
            as(parse("PROMQL index=test step=5m foo[5m] offset 0h").promqlPlan(), RangeSelector.class).evaluation().offset().value(),
            equalTo(Duration.ZERO)
        );
        for (String query : List.of("foo[0s]", "foo[0m] offset 1m", "foo[5m:0s]", "rate(foo[0h])")) {
            ParsingException e = expectThrows(ParsingException.class, () -> new PromqlParser().createStatement(query));
            assertThat(query, e.getMessage(), containsString("zero value specified"));
        }
    }

    public void testCaseInsensitivityKeywords() {
        var promql = parse("PROMQL index=test step=5m avg(foo) BY (pod)");
        assertThat(as(promql.promqlPlan(), UnresolvedPromqlFunction.class).grouping(), equalTo(AcrossSeriesAggregate.Grouping.BY));

        promql = parse("PROMQL index=test step=5m foo OfFsEt 5m");
        assertThat(as(promql.promqlPlan(), InstantSelector.class).evaluation().offset().value(), equalTo(Duration.ofMinutes(5)));
    }

    public void testCaseInsensitivityVectorMatchingKeywords() {

        var promql = parse("PROMQL index=test step=5m foo > Bool On(job) bar");
        VectorBinaryComparison binaryComp = as(promql.promqlPlan(), VectorBinaryComparison.class);
        assertThat(binaryComp.boolMode(), equalTo(true));
        assertThat(binaryComp.match().filter(), equalTo(VectorMatch.Filter.ON));

        promql = parse("PROMQL index=test step=5m foo < IGNORING (job) bar");
        binaryComp = as(promql.promqlPlan(), VectorBinaryComparison.class);
        assertThat(binaryComp.boolMode(), equalTo(false));
        assertThat(binaryComp.match().filter(), equalTo(VectorMatch.Filter.IGNORING));

        promql = parse("PROMQL index=test step=5m foo / ON (job) GROUP_LEFT bar");
        VectorBinaryArithmetic binaryArith = as(promql.promqlPlan(), VectorBinaryArithmetic.class);
        assertThat(binaryArith.match().grouping(), equalTo(VectorMatch.Joining.LEFT));
        assertThat(binaryArith.match().filter(), equalTo(VectorMatch.Filter.ON));

        promql = parse("PROMQL index=test step=5m foo / ON (job) GROUP_RIGHT bar");
        binaryArith = as(promql.promqlPlan(), VectorBinaryArithmetic.class);
        assertThat(binaryArith.match().grouping(), equalTo(VectorMatch.Joining.RIGHT));
        assertThat(binaryArith.match().filter(), equalTo(VectorMatch.Filter.ON));
    }

    public void testCaseInsensitivityModifier() {
        // @ start()
        var promql = parse("PROMQL index=test step=5m start=\"2026-01-01T00:00:00Z\" end=\"2026-01-01T01:00:00Z\" foo @ START()");
        assertThat(as(promql.promqlPlan(), InstantSelector.class).evaluation().at().value(), equalTo(promql.start().value()));

        // @ end()
        promql = parse("PROMQL index=test step=5m start=\"2026-01-01T00:00:00Z\" end=\"2026-01-01T01:00:00Z\" foo @ END()");
        assertThat(as(promql.promqlPlan(), InstantSelector.class).evaluation().at().value(), equalTo(promql.end().value()));

        // like Prometheus, whitespace may separate the parentheses
        promql = parse("PROMQL index=test step=5m start=\"2026-01-01T00:00:00Z\" end=\"2026-01-01T01:00:00Z\" foo @ start ( )");
        assertThat(as(promql.promqlPlan(), InstantSelector.class).evaluation().at().value(), equalTo(promql.start().value()));
    }

    /**
     * Prometheus: {@code offset} and {@code @} bind to their selector before any binary operator, so the operator
     * applies to the modified selector; arithmetic over the offset duration itself needs parentheses.
     */
    public void testModifiersBindBeforeBinaryOperators() {
        // `@ 100` is 100 seconds since the epoch, held as milliseconds
        Long at = 100_000L;
        for (String query : List.of("foo offset 5m > 120", "(foo offset 5m) > 120")) {
            VectorBinaryComparison comparison = as(parse("PROMQL index=test step=5m " + query).promqlPlan(), VectorBinaryComparison.class);
            assertThat(comparison.op(), equalTo(VectorBinaryComparison.ComparisonOp.GT));
            assertModifiers(comparison.left(), Duration.ofMinutes(5), null);
            assertThat(as(comparison.right(), LiteralSelector.class).literal().value(), equalTo(120));
        }

        VectorBinaryComparison comparison = as(
            parse("PROMQL index=test step=5m foo offset -5m > 1").promqlPlan(),
            VectorBinaryComparison.class
        );
        assertModifiers(comparison.left(), Duration.ofMinutes(-5), null);

        VectorBinaryArithmetic arithmetic = as(
            parse("PROMQL index=test step=5m foo offset 5m + bar").promqlPlan(),
            VectorBinaryArithmetic.class
        );
        assertThat(arithmetic.op(), equalTo(VectorBinaryArithmetic.ArithmeticOp.ADD));
        assertModifiers(arithmetic.left(), Duration.ofMinutes(5), null);
        assertModifiers(arithmetic.right(), Duration.ZERO, null);

        VectorBinarySet set = as(parse("PROMQL index=test step=5m foo offset 5m and bar").promqlPlan(), VectorBinarySet.class);
        assertThat(set.op(), equalTo(VectorBinarySet.SetOp.INTERSECT));
        assertModifiers(set.left(), Duration.ofMinutes(5), null);

        set = as(parse("PROMQL index=test step=5m foo unless (foo offset 5m > 120)").promqlPlan(), VectorBinarySet.class);
        assertThat(set.op(), equalTo(VectorBinarySet.SetOp.SUBTRACT));
        assertModifiers(as(set.right(), VectorBinaryComparison.class).left(), Duration.ofMinutes(5), null);

        // the offset is a single literal: `5s - 8` subtracts 8 from the offset selector
        arithmetic = as(parse("PROMQL index=test step=5m foo offset 5s - 8").promqlPlan(), VectorBinaryArithmetic.class);
        assertThat(arithmetic.op(), equalTo(VectorBinaryArithmetic.ArithmeticOp.SUB));
        assertModifiers(arithmetic.left(), Duration.ofSeconds(5), null);

        // parenthesized duration arithmetic is still the offset
        comparison = as(parse("PROMQL index=test step=5m foo offset (5m - 1m) > 1").promqlPlan(), VectorBinaryComparison.class);
        assertModifiers(comparison.left(), Duration.ofMinutes(4), null);
        comparison = as(parse("PROMQL index=test step=5m foo offset -(1m * 2) > 1").promqlPlan(), VectorBinaryComparison.class);
        assertModifiers(comparison.left(), Duration.ofMinutes(-2), null);

        for (String query : List.of("foo @ 100 > 120", "(foo @ 100) > 120")) {
            comparison = as(parse("PROMQL index=test step=5m " + query).promqlPlan(), VectorBinaryComparison.class);
            assertModifiers(comparison.left(), Duration.ZERO, at);
        }
        for (String query : List.of("foo @ 100 offset 5m > 120", "foo offset 5m @ 100 > 120")) {
            comparison = as(parse("PROMQL index=test step=5m " + query).promqlPlan(), VectorBinaryComparison.class);
            assertModifiers(comparison.left(), Duration.ofMinutes(5), at);
        }
        comparison = as(parse("PROMQL index=test step=5m foo offset -5m @ 100 > 1").promqlPlan(), VectorBinaryComparison.class);
        assertModifiers(comparison.left(), Duration.ofMinutes(-5), at);
        arithmetic = as(parse("PROMQL index=test step=5m foo @ 100 offset 5m + bar").promqlPlan(), VectorBinaryArithmetic.class);
        assertModifiers(arithmetic.left(), Duration.ofMinutes(5), at);
        set = as(parse("PROMQL index=test step=5m foo offset 5m @ 100 and bar").promqlPlan(), VectorBinarySet.class);
        assertModifiers(set.left(), Duration.ofMinutes(5), at);
    }

    /** Explicit positive offset signs must preserve the selector's precedence, just like negative signs. */
    public void testExplicitPositiveOffsets() {
        for (String offset : List.of("+5m", "+300", "+(6m - 1m)")) {
            String selector = "foo offset " + offset;
            assertModifiers(parse("PROMQL index=test step=5m " + selector).promqlPlan(), Duration.ofMinutes(5), null);

            VectorBinaryComparison comparison = as(
                parse("PROMQL index=test step=5m " + selector + " > 120").promqlPlan(),
                VectorBinaryComparison.class
            );
            assertThat(comparison.op(), equalTo(VectorBinaryComparison.ComparisonOp.GT));
            assertModifiers(comparison.left(), Duration.ofMinutes(5), null);

            VectorBinaryArithmetic power = as(
                parse("PROMQL index=test step=5m " + selector + " ^ 2").promqlPlan(),
                VectorBinaryArithmetic.class
            );
            assertThat(power.op(), equalTo(VectorBinaryArithmetic.ArithmeticOp.POW));
            assertModifiers(power.left(), Duration.ofMinutes(5), null);

            for (String query : List.of("foo @ 100 offset " + offset, selector + " @ 100")) {
                comparison = as(parse("PROMQL index=test step=5m " + query + " > 120").promqlPlan(), VectorBinaryComparison.class);
                assertModifiers(comparison.left(), Duration.ofMinutes(5), 100_000L);
            }
        }
    }

    /** Prometheus: an offset is a number or a duration, never a string; the grammar rejects one before the builder sees it. */
    public void testStringOffsetIsSyntaxError() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test step=5m foo offset \"5m\""));
        assertThat(e.getMessage(), not(containsString("Expected a duration")));
    }

    private static void assertModifiers(LogicalPlan plan, Duration offset, Long at) {
        InstantSelector selector = as(plan, InstantSelector.class);
        assertThat(selector.evaluation().offsetDuration(), equalTo(offset));
        assertThat(selector.evaluation().at().value(), equalTo(at));
    }

    public void testCaseInsensitivityScalars() {
        var promql = parse("PROMQL index=test step=5m nan");
        assertThat(as(promql.promqlPlan(), LiteralSelector.class).literal().value(), equalTo(Double.NaN));

        promql = parse("PROMQL index=test step=5m Inf");
        assertThat(as(promql.promqlPlan(), LiteralSelector.class).literal().value(), equalTo(Double.POSITIVE_INFINITY));
    }

    /** Like Prometheus, a single underscore may separate the digits of a number. */
    public void testNumbersWithUnderscores() {
        assertThat(as(parse("PROMQL index=test step=5m 1_000").promqlPlan(), LiteralSelector.class).literal().value(), equalTo(1000));
        assertThat(as(parse("PROMQL index=test step=5m 0x_1F").promqlPlan(), LiteralSelector.class).literal().value(), equalTo(31));
        assertThat(as(parse("PROMQL index=test step=5m 1_0.5").promqlPlan(), LiteralSelector.class).literal().value(), equalTo(10.5));
    }

    /** A selector reads NaN and Inf as label names and keeps their text, while an expression reads them as numbers. */
    public void testInfAndNanAsLabelNames() {
        var promql = parse("PROMQL index=test step=5m foo{Inf=\"x\", nan=\"y\"}");
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers.stream().map(LabelMatcher::name).toList(), equalTo(List.of("__name__", "Inf", "nan")));
    }

    /** Like Prometheus, a subquery step can be a number of seconds. */
    public void testSubqueryStepInSeconds() {
        Subquery subquery = parse("PROMQL index=test step=5m foo[5m:1.5]").promqlPlan().collect(Subquery.class).getFirst();
        assertThat(subquery.resolution().value(), equalTo(Duration.ofMillis(1500)));
    }

    /** Like Prometheus, a colon starts a metric name outside brackets, even before a digit, and separates a step inside them. */
    public void testColonStartsMetricNameOutsideBrackets() {
        PromqlParser parser = new PromqlParser();
        for (String name : List.of(":9", ":1foo", ":9:a")) {
            InstantSelector selector = as(parser.createStatement(name + "{job=\"api\"}"), InstantSelector.class);
            assertThat(selector.labelMatchers().matchers().getFirst().getFirstValue(), equalTo(name));
        }
        LogicalPlan plan = parser.createStatement("max_over_time(:9[5m:1])[10m:2m]");
        List<Object> steps = plan.collect(Subquery.class).stream().map(subquery -> subquery.resolution().value()).toList();
        assertThat(steps, containsInAnyOrder(Duration.ofSeconds(1), Duration.ofMinutes(2)));
        assertThat(plan.collect(InstantSelector.class).getFirst().series().sourceText(), equalTo(":9"));
    }

    /** Like Prometheus, a quoted string ends at its line, while a raw string may span lines. */
    public void testQuotedStringsEndAtTheirLine() {
        PromqlParser parser = new PromqlParser();
        for (String quote : List.of("\"", "'")) {
            expectThrows(ParsingException.class, () -> parser.createStatement("foo{a=" + quote + "b\nc" + quote + "}"));
        }
        List<LabelMatcher> matchers = as(parser.createStatement("foo{a=`b\nc`}"), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers.getLast().getFirstValue(), equalTo("b\nc"));
    }

    public void testMatchSameLabelMultipleTimesSuccess() {
        var plan = parse("PROMQL index=test step=5m foo{host!=\"host-1\", host!=\"host-2\"}");
        List<LabelMatcher> matchers = as(plan.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers, hasSize(3));
        assertThat(matchers.get(0).name(), equalTo("__name__"));
        assertThat(matchers.get(0).getFirstValue(), equalTo("foo"));
        assertThat(matchers.get(0).isNegation(), equalTo(false));

        assertThat(matchers.get(1).name(), equalTo("host"));
        assertThat(matchers.get(1).getFirstValue(), equalTo("host-1"));
        assertThat(matchers.get(1).isNegation(), equalTo(true));

        assertThat(matchers.get(2).name(), equalTo("host"));
        assertThat(matchers.get(2).getFirstValue(), equalTo("host-2"));
        assertThat(matchers.get(2).isNegation(), equalTo(true));
    }

    public void testMatchMetricNameMultipleTimesError() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test step=5m foo{__name__=\"bar\"}"));
        assertThat(e.getMessage(), containsString("Metric name must not be defined twice: [foo] or [bar]"));
    }

    // ---- query-as-param tests ----

    public void testQueryAsNamedParam() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m (?query)", paramsAsConstant("query", "foo")),
            PromqlCommand.class
        );
        assertThat(promql.step().value(), equalTo(Duration.ofMinutes(5)));
        assertThat(promql.promqlPlan(), instanceOf(InstantSelector.class));
    }

    public void testQueryAsPositionalParam() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m (?1)", paramsAsConstant(null, "foo")),
            PromqlCommand.class
        );
        assertThat(promql.step().value(), equalTo(Duration.ofMinutes(5)));
        assertThat(promql.promqlPlan(), instanceOf(InstantSelector.class));
    }

    public void testQueryAsParamWithExplicitValueName() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m value=(?query)", paramsAsConstant("query", "foo")),
            PromqlCommand.class
        );
        assertThat(promql.step().value(), equalTo(Duration.ofMinutes(5)));
        assertThat(promql.promqlPlan(), instanceOf(InstantSelector.class));
    }

    public void testQueryAsParamWithAllParamsAsNamedParams() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery(
                "PROMQL step=?step start=?start end=?end index=?index value=(?query)",
                new QueryParams(
                    List.of(
                        paramAsConstant("query", "avg(foo)"),
                        paramAsConstant("step", "1m"),
                        paramAsConstant("start", "2025-10-31T00:00:00Z"),
                        paramAsConstant("end", "2025-10-31T01:00:00Z"),
                        paramAsConstant("index", "my-metrics")
                    )
                )
            ),
            PromqlCommand.class
        );
        assertThat(promql.step().value(), equalTo(Duration.ofMinutes(1)));
        assertThat(promql.start().value(), equalTo(Instant.parse("2025-10-31T00:00:00Z").toEpochMilli()));
        assertThat(promql.end().value(), equalTo(Instant.parse("2025-10-31T01:00:00Z").toEpochMilli()));
        List<UnresolvedRelation> unresolvedRelations = promql.collect(UnresolvedRelation.class);
        assertThat(unresolvedRelations.getFirst().indexPattern().indexPattern(), equalTo("my-metrics"));
    }

    public void testQueryAsNamedParamWithoutParens() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m ?query", paramsAsConstant("query", "foo")),
            PromqlCommand.class
        );
        assertThat(promql.step().value(), equalTo(Duration.ofMinutes(5)));
        assertThat(promql.promqlPlan(), instanceOf(InstantSelector.class));
    }

    public void testQueryAsPositionalParamWithoutParens() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m ?1", paramsAsConstant(null, "foo")),
            PromqlCommand.class
        );
        assertThat(promql.step().value(), equalTo(Duration.ofMinutes(5)));
        assertThat(promql.promqlPlan(), instanceOf(InstantSelector.class));
    }

    public void testQueryAsParamNonStringError() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m (?query)", paramsAsConstant("query", 42))
        );
        assertThat(e.getMessage(), containsString("Parameter [?query] in PromQL expression must be a string"));
    }

    public void testQueryAsParamUnknownParamError() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m (?unknown)", new QueryParams(List.of()))
        );
        assertThat(e.getMessage(), containsString("No value found for parameter [?unknown]"));
    }

    public void testQueryAsParamUnknownNamedParamError() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m (?_typo)", paramsAsConstant("_correct", "foo"))
        );
        assertThat(e.getMessage(), containsString("No value found for parameter [?_typo]"));
    }

    public void testQueryAsParamBlankStringError() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m (?query)", paramsAsConstant("query", ""))
        );
        assertThat(e.getMessage(), containsString("PromQL expression cannot be empty"));
    }

    public void testQueryAsNamedParamWithValueName() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m value=?query", paramsAsConstant("query", "foo")),
            PromqlCommand.class
        );
        assertThat(promql.step().value(), equalTo(Duration.ofMinutes(5)));
        assertThat(promql.promqlPlan(), instanceOf(InstantSelector.class));
        assertThat(promql.valueColumnName(), equalTo("value"));
    }

    // ---- index-as-param tests ----

    public void testIndexAsNamedParam() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=?idx step=5m avg(foo)", paramsAsConstant("idx", "my-metrics")),
            PromqlCommand.class
        );
        List<UnresolvedRelation> unresolvedRelations = promql.collect(UnresolvedRelation.class);
        assertThat(unresolvedRelations.getFirst().indexPattern().indexPattern(), equalTo("my-metrics"));
    }

    public void testIndexAsPositionalParam() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=?1 step=5m avg(foo)", paramsAsConstant(null, "my-metrics")),
            PromqlCommand.class
        );
        List<UnresolvedRelation> unresolvedRelations = promql.collect(UnresolvedRelation.class);
        assertThat(unresolvedRelations.getFirst().indexPattern().indexPattern(), equalTo("my-metrics"));
    }

    public void testIndexAsParamUnknownParamError() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=?unknown step=5m avg(foo)", new QueryParams(List.of()))
        );
        assertThat(e.getMessage(), containsString("No value found for parameter [?unknown]"));
    }

    public void testIndexAsParamNonStringError() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=?idx step=5m avg(foo)", paramsAsConstant("idx", 42))
        );
        assertThat(e.getMessage(), containsString("Parameter [?idx] for index must be a string"));
    }

    public void testTsCollapseAfterPromql() {
        TimeSeriesCollapse collapse = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m (avg(foo)) | TS_COLLAPSE"),
            TimeSeriesCollapse.class
        );
        as(collapse.child(), PromqlCommand.class);
    }

    public void testTsCollapseNotAfterPromql() {
        ParsingException e = assertThrows(ParsingException.class, () -> TEST_PARSER.parseQuery("ROW a = 1 | TS_COLLAPSE"));
        assertThat(e.getMessage(), containsString("TS_COLLAPSE can only appear directly after a PROMQL command"));
    }

    public void testTsCollapseNotDirectlyAfterPromql() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m (avg(foo)) | LIMIT 1 | TS_COLLAPSE")
        );
        assertThat(e.getMessage(), containsString("TS_COLLAPSE can only appear directly after a PROMQL command"));
    }

    // ---- label list identifier parameter tests ----

    public void testNamedIdentifierParamInByLabelList() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery(
                "PROMQL index=test step=5m sum by (cluster, ??_group) (foo)",
                paramsAsConstant("_group", "k8s.pod.name")
            ),
            PromqlCommand.class
        );
        UnresolvedPromqlFunction function = as(promql.promqlPlan(), UnresolvedPromqlFunction.class);
        assertThat(function.grouping(), equalTo(AcrossSeriesAggregate.Grouping.BY));
        assertThat(function.groupingKeys().stream().map(key -> key.name()).toList(), equalTo(List.of("cluster", "k8s.pod.name")));
    }

    public void testPositionalIdentifierParamInWithoutLabelList() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m sum without (??1) (foo)", paramsAsConstant(null, "pod")),
            PromqlCommand.class
        );
        UnresolvedPromqlFunction function = as(promql.promqlPlan(), UnresolvedPromqlFunction.class);
        assertThat(function.grouping(), equalTo(AcrossSeriesAggregate.Grouping.WITHOUT));
        assertThat(function.groupingKeys().stream().map(key -> key.name()).toList(), equalTo(List.of("pod")));
    }

    /** An opening parenthesis after a grouping modifier belongs to its label list, even for scalar operands. */
    public void testGroupLabelsCannotBeParsedAsOperand() {
        PromqlParser parser = new PromqlParser();
        for (String grouping : List.of("group_left", "group_right")) {
            for (String matching : List.of("on(instance)", "ignoring(instance)")) {
                for (String left : List.of("foo", "1")) {
                    for (String right : List.of("(bar)", "(bar and baz)", "(2)")) {
                        for (String operator : List.of("*", "== bool")) {
                            String query = left + " " + operator + " " + matching + " " + grouping + " " + right;
                            expectThrows(ParsingException.class, () -> parser.createStatement(query));
                        }
                    }
                }
            }
        }
    }

    /** An unclosed or malformed label list after a grouping modifier reports the modifier, not the grammar rule that rejected it. */
    public void testInvalidGroupLabelsReportModifier() {
        PromqlParser parser = new PromqlParser();
        for (String grouping : List.of("group_left", "group_right")) {
            for (String labels : List.of("(", "(bar", "(job=\"api\") bar", "(job env) bar")) {
                String query = "foo * on(instance) " + grouping + " " + labels;
                ParsingException e = expectThrows(ParsingException.class, () -> parser.createStatement(query));
                assertThat(query, e.getErrorMessage(), equalTo("Invalid label list after [" + grouping + "]"));
            }
        }
    }

    /** Folding must not erase the ON/GROUP overlap, including when the group list is a subset of the matching list. */
    public void testOnAndGroupLabelsMustBeDisjointBeforeFolding() {
        PromqlParser parser = new PromqlParser();
        for (String grouping : List.of("group_left", "group_right")) {
            for (String matching : List.of("on(instance)", "on(instance,job)")) {
                for (String operands : List.of("foo + %s bar", "1 + %s 2", "(1 + 2) == bool %s 3")) {
                    String query = String.format(Locale.ROOT, operands, matching + " " + grouping + "(instance)");
                    ParsingException e = expectThrows(ParsingException.class, () -> parser.createStatement(query));
                    assertThat(e.getErrorMessage(), containsString("must not occur in ON and GROUP clause at once"));
                }
            }
        }
    }

    /** Named matching labels require two instant vectors, including scalars returned by unresolved function calls. */
    public void testNonEmptyMatchingLabelsRejectScalarOperands() {
        PromqlParser parser = new PromqlParser();
        for (String matching : List.of("on(instance)", "ignoring(instance)")) {
            for (String grouping : List.of("", " group_left(extra)", " group_right(extra)")) {
                for (String operands : List.of(
                    "1 + %s 2",
                    "foo + %s 2",
                    "1 + %s foo",
                    "scalar(foo) + %s bar",
                    "foo + %s scalar(bar)",
                    "(scalar(foo) + scalar(bar)) + %s baz",
                    "1 == bool %s 2"
                )) {
                    String query = String.format(Locale.ROOT, operands, matching + grouping);
                    ParsingException e = expectThrows(ParsingException.class, () -> parser.createStatement(query));
                    assertThat(e.getErrorMessage(), containsString("Vector matching only allowed between instant vectors"));
                }
            }
        }
    }

    /** Prometheus discards matching with no matching labels for scalars, even when group labels are present. */
    public void testEmptyMatchingLabelsPreserveScalarFolding() {
        PromqlParser parser = new PromqlParser();
        for (String matching : List.of("on()", "ignoring()")) {
            for (String grouping : List.of("", " group_left()", " group_right()", " group_left(extra)", " group_right(extra)")) {
                String modifier = matching + grouping;
                LiteralSelector arithmetic = as(parser.createStatement("1 + " + modifier + " 2"), LiteralSelector.class);
                assertThat(arithmetic.literal().value(), equalTo(3.0));
                LiteralSelector comparison = as(parser.createStatement("1 < bool " + modifier + " 2"), LiteralSelector.class);
                assertThat(comparison.literal().value(), equalTo(1));
                for (String operands : List.of("foo + %s 2", "1 + %s foo", "scalar(foo) + %s bar")) {
                    String query = String.format(Locale.ROOT, operands, modifier);
                    VectorBinaryArithmetic binary = as(parser.createStatement(query), VectorBinaryArithmetic.class);
                    assertSame(VectorMatch.NONE, binary.match());
                }
            }
        }
    }

    /** Explicit empty group labels allow a parenthesized operand; a sign after group labels starts a unary operand. */
    public void testExplicitGroupLabelsPreserveParenthesizedAndUnaryOperands() {
        PromqlParser parser = new PromqlParser();
        for (String grouping : List.of("group_left", "group_right")) {
            for (String matching : List.of("on(instance)", "ignoring(instance)")) {
                for (String right : List.of("() (bar)", "(extra) (bar)", "(extra) +bar", "(extra) -bar")) {
                    String query = "foo * " + matching + " " + grouping + right;
                    VectorBinaryArithmetic binary = as(parser.createStatement(query), VectorBinaryArithmetic.class);
                    assertThat(binary.match().filterLabels(), equalTo(Set.of("instance")));
                    assertThat(binary.right().collect(InstantSelector.class).getFirst().series().sourceText(), equalTo("bar"));
                }
            }
        }
    }

    public void testNamedIdentifierParamsInOnAndGroupLeftLabelLists() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery(
                "PROMQL index=test step=5m foo + on(cluster, ??_on) group_left(??_include) bar",
                new QueryParams(List.of(paramAsConstant("_on", "job"), paramAsConstant("_include", "pod")))
            ),
            PromqlCommand.class
        );
        VectorMatch match = as(promql.promqlPlan(), VectorBinaryArithmetic.class).match();
        assertThat(match.filter(), equalTo(VectorMatch.Filter.ON));
        assertThat(match.filterLabels(), equalTo(Set.of("cluster", "job")));
        assertThat(match.grouping(), equalTo(VectorMatch.Joining.LEFT));
        assertThat(match.groupingLabels(), equalTo(Set.of("pod")));
    }

    public void testPositionalIdentifierParamsInIgnoringAndGroupRightLabelLists() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery(
                "PROMQL index=test step=5m foo / ignoring(??1) group_right(??2) bar",
                new QueryParams(List.of(paramAsConstant(null, "instance"), paramAsConstant(null, "zone")))
            ),
            PromqlCommand.class
        );
        VectorMatch match = as(promql.promqlPlan(), VectorBinaryArithmetic.class).match();
        assertThat(match.filter(), equalTo(VectorMatch.Filter.IGNORING));
        assertThat(match.filterLabels(), equalTo(Set.of("instance")));
        assertThat(match.grouping(), equalTo(VectorMatch.Joining.RIGHT));
        assertThat(match.groupingLabels(), equalTo(Set.of("zone")));
    }

    /** A matching modifier names PromQL labels: one spelled with the passthrough prefix is the label itself. */
    public void testMatchingModifierLabelsDropPassthroughPrefix() {
        PromqlParser parser = new PromqlParser();
        VectorMatch on = as(
            parser.createStatement("foo * on(labels.job, instance) group_left(labels.pod) bar"),
            VectorBinaryArithmetic.class
        ).match();
        assertThat(on.filterLabels(), equalTo(Set.of("job", "instance")));
        assertThat(on.groupingLabels(), equalTo(Set.of("pod")));

        VectorMatch ignoring = as(
            parser.createStatement("foo / ignoring(labels.instance) group_right(zone) bar"),
            VectorBinaryArithmetic.class
        ).match();
        assertThat(ignoring.filterLabels(), equalTo(Set.of("instance")));
        assertThat(ignoring.groupingLabels(), equalTo(Set.of("zone")));

        // One label in both clauses stays an error when the two spell it differently.
        ParsingException e = assertThrows(ParsingException.class, () -> parser.createStatement("foo * on(job) group_left(labels.job) bar"));
        assertThat(e.getMessage(), containsString("Label [job] must not occur in ON and GROUP clause at once"));
    }

    public void testUnknownIdentifierParamInLabelList() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m sum by (??_missing) (foo)", new QueryParams())
        );
        assertThat(e.getMessage(), containsString("Parameter [??_missing] value not found"));
    }

    public void testUnknownIdentifierParamInStandalonePromqlParser() {
        ParsingException e = assertThrows(ParsingException.class, () -> new PromqlParser().createStatement("sum by (??_missing) (foo)"));
        assertThat(e.getMessage(), containsString("Parameter [??_missing] value not found"));
    }

    public void testNullIdentifierParamInLabelList() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m sum by (??_group) (foo)", paramsAsConstant("_group", null))
        );
        assertThat(e.getMessage(), containsString("Query parameter [??_group] is null"));
    }

    public void testListIdentifierParamInLabelList() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery(
                "PROMQL index=test step=5m sum by (??_group) (foo)",
                paramsAsConstant("_group", List.of("pod", "cluster"))
            )
        );
        assertThat(e.getMessage(), containsString("Query parameter [??_group] is a list; expected a single label name"));
    }

    public void testPatternParamCannotBeUsedAsLabelListIdentifier() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery(
                "PROMQL index=test step=5m sum by (??_group) (foo)",
                new QueryParams(List.of(paramAsPattern("_group", "pod*")))
            )
        );
        assertThat(
            e.getMessage(),
            containsString("Query parameter [??_group][_group] declared as a pattern, cannot be used as an identifier")
        );
    }

    // ---- label matcher parameter tests ----

    public void testLabelMatcherWithNamedParam() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{host=?_host}", paramsAsConstant("_host", "server-1")),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers, hasSize(2));
        assertThat(matchers.get(0).name(), equalTo("__name__"));
        assertThat(matchers.get(0).getFirstValue(), equalTo("foo"));
        assertThat(matchers.get(1).name(), equalTo("host"));
        assertThat(matchers.get(1).getFirstValue(), equalTo("server-1"));
        assertThat(matchers.get(1).matcher(), equalTo(LabelMatcher.Matcher.EQ));
    }

    public void testLabelMatcherWithPositionalParam() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{host=?1}", paramsAsConstant(null, "server-1")),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers, hasSize(2));
        assertThat(matchers.get(1).name(), equalTo("host"));
        assertThat(matchers.get(1).getFirstValue(), equalTo("server-1"));
    }

    public void testLabelMatcherWithRegexParam() {
        // When user explicitly uses =~, they opt into regex semantics - no escaping
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{host=~?_pattern}", paramsAsConstant("_pattern", "server-.*")),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers, hasSize(2));
        assertThat(matchers.get(1).name(), equalTo("host"));
        // Passed through as-is - user controls the regex
        assertThat(matchers.get(1).getFirstValue(), equalTo("server-.*"));
        assertThat(matchers.get(1).matcher(), equalTo(LabelMatcher.Matcher.REG));
    }

    public void testLabelMatcherWithNegationParam() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{host!=?_host}", paramsAsConstant("_host", "server-1")),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers.get(1).matcher(), equalTo(LabelMatcher.Matcher.NEQ));
    }

    public void testLabelMatcherWithNegationRegexParam() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{host!~?_pattern}", paramsAsConstant("_pattern", "test-.*")),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers.get(1).matcher(), equalTo(LabelMatcher.Matcher.NREG));
    }

    public void testLabelMatcherWithMultiValueParamRegex() {
        // Multi-value param with regex matcher creates a multi-value LabelMatcher
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery(
                "PROMQL index=test step=5m foo{service=~?_services}",
                paramsAsConstant("_services", List.of("api", "web", "worker"))
            ),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers, hasSize(2));
        assertThat(matchers.get(1).name(), equalTo("service"));
        assertThat(matchers.get(1).isMultiValue(), equalTo(true));
        assertThat(matchers.get(1).values(), equalTo(List.of("api", "web", "worker")));
        assertThat(matchers.get(1).matcher(), equalTo(LabelMatcher.Matcher.REG));
    }

    public void testLabelMatcherWithMultiValueParamNegationRegex() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{env!~?_envs}", paramsAsConstant("_envs", List.of("test", "dev"))),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers.get(1).isMultiValue(), equalTo(true));
        assertThat(matchers.get(1).values(), equalTo(List.of("test", "dev")));
        assertThat(matchers.get(1).matcher(), equalTo(LabelMatcher.Matcher.NREG));
    }

    public void testLabelMatcherWithMultiValueRegexParam() {
        // When user explicitly uses =~ with multi-value, each value is treated as a regex pattern
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery(
                "PROMQL index=test step=5m foo{host=~?_hosts}",
                paramsAsConstant("_hosts", List.of("server.*", "web-[0-9]+"))
            ),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers.get(1).isMultiValue(), equalTo(true));
        assertThat(matchers.get(1).values(), equalTo(List.of("server.*", "web-[0-9]+")));
        assertThat(matchers.get(1).matcher(), equalTo(LabelMatcher.Matcher.REG));
    }

    public void testLabelMatcherWithMultiValueExactParamLiteral() {
        // Multi-value with = creates multi-value LabelMatcher (translated to IN clause at optimizer)
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery(
                "PROMQL index=test step=5m foo{host=?_hosts}",
                paramsAsConstant("_hosts", List.of("k8s.pod.name", "service.api"))
            ),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        // Values preserved as literals without escaping
        assertThat(matchers.get(1).isMultiValue(), equalTo(true));
        assertThat(matchers.get(1).values(), equalTo(List.of("k8s.pod.name", "service.api")));
        assertThat(matchers.get(1).matcher(), equalTo(LabelMatcher.Matcher.EQ));
    }

    public void testLabelMatcherWithSingleValueRegexParamNoEscape() {
        // Single value with explicit =~ - no escaping, user controls regex
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{host=~?_host}", paramsAsConstant("_host", "k8s.pod.*")),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers.get(1).getFirstValue(), equalTo("k8s.pod.*"));
        assertThat(matchers.get(1).matcher(), equalTo(LabelMatcher.Matcher.REG));
    }

    public void testLabelMatcherWithSingleValueExactParamNoEscape() {
        // Single value with exact matcher should NOT be escaped (goes through Automata.makeString)
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{host=?_host}", paramsAsConstant("_host", "k8s.pod.name")),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        // No escaping for exact match - the value is used literally by Automata.makeString
        assertThat(matchers.get(1).getFirstValue(), equalTo("k8s.pod.name"));
        assertThat(matchers.get(1).matcher(), equalTo(LabelMatcher.Matcher.EQ));
    }

    public void testLabelMatcherWithNumericParam() {
        // Numeric params should be converted to strings
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{status_code=?_code}", paramsAsConstant("_code", 200)),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers.get(1).name(), equalTo("status_code"));
        assertThat(matchers.get(1).getFirstValue(), equalTo("200"));
    }

    public void testLabelMatcherWithBooleanParam() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{enabled=?_flag}", paramsAsConstant("_flag", true)),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers.get(1).getFirstValue(), equalTo("true"));
    }

    public void testLabelMatcherWithMultipleParams() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery(
                "PROMQL index=test step=5m foo{host=?_host, env=?_env, service=~?_services}",
                new QueryParams(
                    List.of(
                        paramAsConstant("_host", "server-1"),
                        paramAsConstant("_env", "prod"),
                        paramAsConstant("_services", List.of("api", "web"))
                    )
                )
            ),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers, hasSize(4));
        assertThat(matchers.get(1).name(), equalTo("host"));
        assertThat(matchers.get(1).getFirstValue(), equalTo("server-1"));
        assertThat(matchers.get(2).name(), equalTo("env"));
        assertThat(matchers.get(2).getFirstValue(), equalTo("prod"));
        assertThat(matchers.get(3).name(), equalTo("service"));
        assertThat(matchers.get(3).isMultiValue(), equalTo(true));
        assertThat(matchers.get(3).values(), equalTo(List.of("api", "web")));
    }

    public void testLabelMatcherParamUnknownError() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{host=?_unknown}", new QueryParams(List.of()))
        );
        assertThat(e.getMessage(), containsString("Parameter [?_unknown] value not found"));
    }

    public void testLabelMatcherMultiValueWithExactMatcher() {
        // Multi-value params with = create a multi-value LabelMatcher (translated to IN clause)
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery(
                "PROMQL index=test step=5m foo{host=?_hosts}",
                paramsAsConstant("_hosts", List.of("server-1", "server-2"))
            ),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers, hasSize(2));
        assertThat(matchers.get(1).name(), equalTo("host"));
        // Multi-value preserved as list
        assertThat(matchers.get(1).isMultiValue(), equalTo(true));
        assertThat(matchers.get(1).values(), equalTo(List.of("server-1", "server-2")));
        // Stays as EQ (translated to IN at optimizer level)
        assertThat(matchers.get(1).matcher(), equalTo(LabelMatcher.Matcher.EQ));
    }

    public void testLabelMatcherMultiValueWithNegationMatcher() {
        // Multi-value params with != create a multi-value LabelMatcher (translated to NOT IN clause)
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{env!=?_envs}", paramsAsConstant("_envs", List.of("test", "dev"))),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers.get(1).name(), equalTo("env"));
        assertThat(matchers.get(1).isMultiValue(), equalTo(true));
        assertThat(matchers.get(1).values(), equalTo(List.of("test", "dev")));
        // Stays as NEQ (translated to NOT IN at optimizer level)
        assertThat(matchers.get(1).matcher(), equalTo(LabelMatcher.Matcher.NEQ));
    }

    public void testLabelMatcherEmptyListParamError() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{host=~?_hosts}", paramsAsConstant("_hosts", List.of()))
        );
        assertThat(e.getMessage(), containsString("Parameter [?_hosts]"));
        assertThat(e.getMessage(), containsString("cannot be an empty list"));
    }

    public void testLabelMatcherMixedLiteralAndParam() {
        // Mix of literal and param values in label matchers
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{host=\"server-1\", env=?_env}", paramsAsConstant("_env", "prod")),
            PromqlCommand.class
        );
        List<LabelMatcher> matchers = as(promql.promqlPlan(), InstantSelector.class).labelMatchers().matchers();
        assertThat(matchers, hasSize(3));
        assertThat(matchers.get(1).name(), equalTo("host"));
        assertThat(matchers.get(1).getFirstValue(), equalTo("server-1"));
        assertThat(matchers.get(2).name(), equalTo("env"));
        assertThat(matchers.get(2).getFirstValue(), equalTo("prod"));
    }

    public void testLabelMatcherParamInRangeSelector() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m rate(foo{host=?_host}[5m])", paramsAsConstant("_host", "server-1")),
            PromqlCommand.class
        );
        List<RangeSelector> rangeSelectors = promql.promqlPlan().collect(RangeSelector.class);
        assertThat(rangeSelectors, hasSize(1));
        List<LabelMatcher> matchers = rangeSelectors.getFirst().labelMatchers().matchers();
        assertThat(matchers.get(1).name(), equalTo("host"));
        assertThat(matchers.get(1).getFirstValue(), equalTo("server-1"));
    }

    public void testLabelMatcherSameParamUsedMultipleTimes() {
        PromqlCommand promql = as(
            TEST_PARSER.parseQuery("PROMQL index=test step=5m foo{host=?_val} + bar{host=?_val}", paramsAsConstant("_val", "server-1")),
            PromqlCommand.class
        );
        List<InstantSelector> selectors = promql.promqlPlan().collect(InstantSelector.class);
        assertThat(selectors, hasSize(2));
        for (InstantSelector selector : selectors) {
            assertThat(selector.labelMatchers().matchers().get(1).getFirstValue(), equalTo("server-1"));
        }
    }

    public void testPromqlExpressionTooLarge() {
        String query = "m".repeat(PromqlParser.MAX_LENGTH + 1);
        ParsingException e = assertThrows(ParsingException.class, () -> new PromqlParser().createStatement(query));
        assertThat(e.getMessage(), containsString("PromQL statement is too large"));
    }

    public void testPromqlBinaryOperatorChainRejected() {
        // security#12593: a long chain of binary operators must be rejected before ANTLR builds the parse tree
        String query = "m" + " + m".repeat(PromqlParser.MAX_BINARY_OPERATORS + 500);
        ParsingException e = assertThrows(ParsingException.class, () -> new PromqlParser().createStatement(query));
        assertThat(e.getMessage(), containsString("exceeded the maximum number of binary operators allowed"));
    }

    public void testPromqlDeepParenthesesRejected() {
        String query = "(".repeat(PromqlAstBuilder.MAX_EXPRESSION_DEPTH + 10)
            + "m"
            + ")".repeat(PromqlAstBuilder.MAX_EXPRESSION_DEPTH + 10);
        ParsingException e = assertThrows(ParsingException.class, () -> new PromqlParser().createStatement(query));
        assertThat(e.getMessage(), containsString("exceeded the maximum expression depth allowed"));
    }

    public void testPromqlCommandBinaryOperatorChainRejectedEndToEnd() {
        // Same attack shape as security#12593 but through the full PROMQL source command; must fail fast
        // with a ParsingException (400) rather than exhausting the heap.
        String inner = "m" + " + m".repeat(PromqlParser.MAX_BINARY_OPERATORS + 500);
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test step=5m (" + inner + ")"));
        assertThat(e.getMessage(), containsString("exceeded the maximum number of binary operators allowed"));
    }

    public void testBuilderErrorLocation() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test step=5m foo and on(job) group_left bar"));
        assertThat(e.getMessage(), containsString("line 1:35: No grouping [LEFT] allowed for [and] operator"));
    }

    public void testBuilderErrorLocationMultiline() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test step=5m foo\nand on(job) group_left bar"));
        assertThat(e.getMessage(), containsString("line 2:5: No grouping [LEFT] allowed for [and] operator"));
    }

    public void testBuilderErrorLocationStandalone() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> new PromqlParser().createStatement("foo and on(job) group_left bar")
        );
        assertThat(e.getMessage(), containsString("line 1:9: No grouping [LEFT] allowed for [and] operator"));
    }

    public void testBuilderErrorLocationStandaloneMultiline() {
        ParsingException e = assertThrows(
            ParsingException.class,
            () -> new PromqlParser().createStatement("foo\nand on(job) group_left bar")
        );
        assertThat(e.getMessage(), containsString("line 2:5: No grouping [LEFT] allowed for [and] operator"));
    }

    public void testSyntaxErrorLocation() {
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test step=5m foo{not valid}"));
        assertThat(e.getMessage(), containsString("line 1:35: extraneous input 'valid' expecting '}'"));
    }

    public void testSyntaxErrorLocationMultiline() {
        // the PromQL query starts at foo on line 2, so its second line is line 3
        ParsingException e = assertThrows(ParsingException.class, () -> parse("PROMQL index=test step=5m (\nfoo +\nfoo{not valid})"));
        assertThat(e.getMessage(), containsString("line 3:9: extraneous input 'valid' expecting '}'"));
    }

    public void testSyntaxErrorLocationStandaloneMultiline() {
        ParsingException e = assertThrows(ParsingException.class, () -> new PromqlParser().createStatement("foo +\nfoo{not valid}"));
        assertThat(e.getMessage(), containsString("line 2:9: extraneous input 'valid' expecting '}'"));
    }

    private static PromqlCommand parse(String query) {
        return as(TEST_PARSER.parseQuery(query), PromqlCommand.class);
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

}
