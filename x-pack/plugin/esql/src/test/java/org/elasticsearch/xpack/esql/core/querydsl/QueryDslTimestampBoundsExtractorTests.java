/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.querydsl;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor.BoundSemantics;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor.OpenTimestampBounds;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor.TimestampBounds;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.dsltranslate.QueryDslTranslator;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.ConfigurationBuilder;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongSupplier;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class QueryDslTimestampBoundsExtractorTests extends ESTestCase {

    private static final long EPOCH_SECOND_2024_06_15 = 1_718_409_600L;
    private static final long EPOCH_SECOND_2024_06_16 = 1_718_496_000L;

    public void testExtractTimestampBoundsFromRangeQuery() {
        Instant start = Instant.parse("2025-01-01T00:00:00Z");
        Instant end = Instant.parse("2025-01-02T00:00:00Z");
        var filter = new RangeQueryBuilder("@timestamp").format("epoch_millis").gte(start.toEpochMilli()).lte(end.toEpochMilli());

        TimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter);
        assertThat(bounds, notNullValue());
        assertThat(bounds.start(), equalTo(start));
        assertThat(bounds.end(), equalTo(end));
    }

    public void testExtractTimestampBoundsFromBoolQuery() {
        Instant start = Instant.parse("2025-01-01T00:00:00Z");
        Instant end = Instant.parse("2025-01-02T00:00:00Z");
        var rangeFilter = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time").gte(start.toString()).lte(end.toString());
        var boolFilter = new BoolQueryBuilder().filter(rangeFilter).filter(new TermQueryBuilder("status", "active"));

        TimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(boolFilter);
        assertThat(bounds, notNullValue());
        assertThat(bounds.start(), equalTo(start));
        assertThat(bounds.end(), equalTo(end));
    }

    public void testExtractTimestampBoundsFromNestedBoolQuery() {
        Instant start = Instant.parse("2025-01-01T00:00:00Z");
        Instant end = Instant.parse("2025-01-02T00:00:00Z");
        var rangeFilter = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time").gte(start.toString()).lte(end.toString());
        var innerBool = new BoolQueryBuilder().must(rangeFilter);
        var outerBool = new BoolQueryBuilder().filter(innerBool);

        TimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(outerBool);
        assertThat(bounds, notNullValue());
        assertThat(bounds.start(), equalTo(start));
        assertThat(bounds.end(), equalTo(end));
    }

    public void testExtractTimestampBoundsNoTimestampField() {
        var filter = new RangeQueryBuilder("other_field").format("strict_date_optional_time").gte(100).lte(200);

        TimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter);
        assertThat(bounds, nullValue());
    }

    public void testExtractTimestampBoundsNullFilter() {
        assertThat(QueryDslTimestampBoundsExtractor.extractTimestampBounds(null), nullValue());
    }

    public void testExtractTimestampBoundsFromStringDates() {
        var filter = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time")
            .gte("2025-01-01T00:00:00Z")
            .lte("2025-01-02T00:00:00Z");

        TimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter);
        assertThat(bounds, notNullValue());
        assertThat(bounds.start(), equalTo(Instant.parse("2025-01-01T00:00:00Z")));
        assertThat(bounds.end(), equalTo(Instant.parse("2025-01-02T00:00:00Z")));
    }

    public void testExtractTimestampBoundsDateMathDoesNotThrow() {
        var filter = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time").gte("now-15m").lte("now");

        TimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter);
        assertThat(bounds, nullValue());
    }

    public void testExtractTimestampBoundsInvalidValueDoesNotThrow() {
        var filter = new RangeQueryBuilder("@timestamp").format("epoch_millis").gte("not_a_timestamp").lte("1735776000000");

        TimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter);
        assertThat(bounds, nullValue());
    }

    public void testIgnoresRangeInShouldClause() {
        var range = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time")
            .gte("2025-01-01T00:00:00Z")
            .lte("2025-01-02T00:00:00Z");
        var filter = new BoolQueryBuilder().should(range);

        assertThat(QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter), nullValue());
    }

    public void testIgnoresRangeInMustNotClause() {
        var range = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time")
            .gte("2025-01-01T00:00:00Z")
            .lte("2025-01-02T00:00:00Z");
        var filter = new BoolQueryBuilder().mustNot(range);

        assertThat(QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter), nullValue());
    }

    public void testFilterRangeExtractedShouldRangeIgnored() {
        Instant filterStart = Instant.parse("2025-01-01T00:00:00Z");
        Instant filterEnd = Instant.parse("2025-01-02T00:00:00Z");
        var filterRange = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time")
            .gte(filterStart.toString())
            .lte(filterEnd.toString());
        var shouldRange = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time")
            .gte("2025-06-01T00:00:00Z")
            .lte("2025-06-30T00:00:00Z");
        var filter = new BoolQueryBuilder().filter(filterRange).should(shouldRange);

        TimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter);
        assertThat(bounds, notNullValue());
        assertThat(bounds.start(), equalTo(filterStart));
        assertThat(bounds.end(), equalTo(filterEnd));
    }

    public void testIgnoresRangeNestedInsideShouldSubtree() {
        var range = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time")
            .gte("2025-01-01T00:00:00Z")
            .lte("2025-01-02T00:00:00Z");
        var innerBool = new BoolQueryBuilder().should(range);
        var outerBool = new BoolQueryBuilder().must(innerBool);

        assertThat(QueryDslTimestampBoundsExtractor.extractTimestampBounds(outerBool), nullValue());
    }

    public void testExtractTimestampBoundsFromSplitRangeClauses() {
        Instant start = Instant.parse("2025-01-01T00:00:00Z");
        Instant end = Instant.parse("2025-01-02T00:00:00Z");
        var lowerBound = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time").gte(start.toString());
        var upperBound = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time").lt(end.toString());
        var filter = new BoolQueryBuilder().filter(lowerBound).filter(upperBound);

        TimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter);
        assertThat(bounds, notNullValue());
        assertThat(bounds.start(), equalTo(start));
        assertThat(bounds.end(), equalTo(end));
    }

    public void testExtractTimestampBoundsUsesMostRestrictiveMatchingBounds() {
        Instant start = Instant.parse("2025-01-01T00:00:00Z");
        Instant narrowedStart = Instant.parse("2025-01-01T12:00:00Z");
        Instant end = Instant.parse("2025-01-02T00:00:00Z");
        Instant narrowedEnd = Instant.parse("2025-01-01T18:00:00Z");
        var narrowedFilter = new BoolQueryBuilder().filter(
            new RangeQueryBuilder("@timestamp").format("strict_date_optional_time").gte(narrowedStart.toString())
        ).filter(new RangeQueryBuilder("@timestamp").format("strict_date_optional_time").lt(narrowedEnd.toString()));
        var filter = new BoolQueryBuilder().filter(
            new RangeQueryBuilder("@timestamp").format("strict_date_optional_time").gte(start.toString()).lte(end.toString())
        ).must(narrowedFilter);

        TimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter);
        assertThat(bounds, notNullValue());
        assertThat(bounds.start(), equalTo(narrowedStart));
        assertThat(bounds.end(), equalTo(narrowedEnd));
    }

    public void testExtractTimestampBoundsUsesTimeZone() {
        var filter = new RangeQueryBuilder("@timestamp").timeZone("+02:00").gte("2025-01-01T00:00:00").lt("2025-01-02T00:00:00");

        TimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter);
        assertThat(bounds, notNullValue());
        assertThat(bounds.start(), equalTo(Instant.parse("2024-12-31T22:00:00Z")));
        assertThat(bounds.end(), equalTo(Instant.parse("2025-01-01T22:00:00Z")));
    }

    public void testExtractTimestampBoundsDateMathUsesSuppliedNow() {
        Instant now = Instant.parse("2025-01-02T12:00:00Z");
        var filter = new RangeQueryBuilder("@timestamp").gte("now-15m").lte("now");

        TimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter, now::toEpochMilli);
        assertThat(bounds, notNullValue());
        assertThat(bounds.start(), equalTo(now.minus(Duration.ofMinutes(15))));
        assertThat(bounds.end(), equalTo(now));
    }

    public void testExtractTimestampBoundsWithoutExplicitFormat() {
        Instant start = Instant.parse("2025-01-01T00:00:00Z");
        Instant end = Instant.parse("2025-01-02T00:00:00Z");
        var filter = new RangeQueryBuilder("@timestamp").gte(start.toString()).lte(end.toString());

        TimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter);
        assertThat(bounds, notNullValue());
        assertThat(bounds.start(), equalTo(start));
        assertThat(bounds.end(), equalTo(end));
    }

    public void testExtractTimestampBoundsReturnsNullForInvertedRange() {
        // Intersecting two non-overlapping ranges produces start > end
        var wide = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time")
            .gte("2025-01-01T00:00:00Z")
            .lte("2025-01-01T12:00:00Z");
        var narrow = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time")
            .gte("2025-01-02T00:00:00Z")
            .lte("2025-01-02T12:00:00Z");
        var filter = new BoolQueryBuilder().filter(wide).filter(narrow);

        assertThat(QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter), nullValue());
    }

    /**
     * A filter with one end has no {@link TimestampBounds}, but the end that it does set is there for a caller that gets the
     * other one elsewhere.
     */
    public void testExtractOpenTimestampBounds() {
        Instant start = Instant.parse("2025-01-01T00:00:00Z");
        Instant end = Instant.parse("2025-01-02T00:00:00Z");
        LongSupplier now = () -> end.toEpochMilli();
        var from = new RangeQueryBuilder("@timestamp").gte(start.toEpochMilli());
        var to = new RangeQueryBuilder("@timestamp").lte(end.toEpochMilli());

        assertThat(QueryDslTimestampBoundsExtractor.extractTimestampBounds(from, now, BoundSemantics.RANGE_QUERY), nullValue());
        assertThat(
            QueryDslTimestampBoundsExtractor.extractOpenTimestampBounds(from, now, BoundSemantics.RANGE_QUERY),
            equalTo(new OpenTimestampBounds(start, null))
        );
        assertThat(
            QueryDslTimestampBoundsExtractor.extractOpenTimestampBounds(to, now, BoundSemantics.RANGE_QUERY),
            equalTo(new OpenTimestampBounds(null, end))
        );
        assertThat(
            QueryDslTimestampBoundsExtractor.extractOpenTimestampBounds(
                new BoolQueryBuilder().filter(from).filter(to),
                now,
                BoundSemantics.RANGE_QUERY
            ),
            equalTo(new OpenTimestampBounds(start, end))
        );

        // No bounds at all, or bounds that cannot be read, are no bounds here either
        var noTimestamp = new TermQueryBuilder("host", "a");
        assertThat(QueryDslTimestampBoundsExtractor.extractOpenTimestampBounds(null, now, BoundSemantics.RANGE_QUERY), nullValue());
        assertThat(QueryDslTimestampBoundsExtractor.extractOpenTimestampBounds(noTimestamp, now, BoundSemantics.RANGE_QUERY), nullValue());
        var unparseable = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time").gte("not-a-date");
        assertThat(QueryDslTimestampBoundsExtractor.extractOpenTimestampBounds(unparseable, now, BoundSemantics.RANGE_QUERY), nullValue());

        // A clause that cannot be read is left out, the others still count
        assertThat(
            QueryDslTimestampBoundsExtractor.extractOpenTimestampBounds(
                new BoolQueryBuilder().filter(from).filter(to).filter(unparseable),
                now,
                BoundSemantics.RANGE_QUERY
            ),
            equalTo(new OpenTimestampBounds(start, end))
        );
        assertThat(
            QueryDslTimestampBoundsExtractor.extractTimestampBounds(
                new BoolQueryBuilder().filter(from).filter(to).filter(unparseable),
                now,
                BoundSemantics.RANGE_QUERY
            ),
            nullValue()
        );

        // A start after the end is no bounds, unless the two are within the millisecond that a date field holds them as
        var inverted = new BoolQueryBuilder().filter(new RangeQueryBuilder("@timestamp").gte(end.toEpochMilli()))
            .filter(new RangeQueryBuilder("@timestamp").lte(start.toEpochMilli()));
        assertThat(QueryDslTimestampBoundsExtractor.extractOpenTimestampBounds(inverted, now, BoundSemantics.RANGE_QUERY), nullValue());
        var sameMillisecond = new RangeQueryBuilder("@timestamp").gte("2025-01-01T00:00:00.000900Z").lte("2025-01-01T00:00:00.000100Z");
        assertThat(QueryDslTimestampBoundsExtractor.extractTimestampBounds(sameMillisecond, now, BoundSemantics.RANGE_QUERY), nullValue());
        OpenTimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractOpenTimestampBounds(
            sameMillisecond,
            now,
            BoundSemantics.RANGE_QUERY
        );
        assertThat(bounds, notNullValue());
        assertThat(bounds.start(), equalTo(Instant.parse("2025-01-01T00:00:00.000900Z")));
        assertThat(bounds.end().toEpochMilli(), equalTo(start.toEpochMilli()));
    }

    /**
     * {@link BoundSemantics#ZONED_RANGE_QUERY} reads a clause with a time zone, which {@link BoundSemantics#RANGE_QUERY}
     * leaves out, and rounds its upper end up, which {@link BoundSemantics#LEGACY} does not.
     */
    public void testZonedRangeQueryBounds() {
        LongSupplier now = () -> 0L;
        Instant start = Instant.parse("2024-12-31T23:00:00Z");
        var zoned = new RangeQueryBuilder("@timestamp").gte("2025-01-01").lte("2025-01-02").timeZone("+01:00");

        assertThat(QueryDslTimestampBoundsExtractor.extractTimestampBounds(zoned, now, BoundSemantics.RANGE_QUERY), nullValue());
        assertThat(
            QueryDslTimestampBoundsExtractor.extractTimestampBounds(zoned, now, BoundSemantics.LEGACY),
            equalTo(new TimestampBounds(start, Instant.parse("2025-01-01T23:00:00Z")))
        );
        assertThat(
            QueryDslTimestampBoundsExtractor.extractTimestampBounds(zoned, now, BoundSemantics.ZONED_RANGE_QUERY),
            equalTo(new TimestampBounds(start, Instant.parse("2025-01-02T22:59:59.999999999Z")))
        );

        // Without a time zone it is RANGE_QUERY
        var plain = new RangeQueryBuilder("@timestamp").gt("2025-01-01").lte("2025-01-02");
        assertThat(
            QueryDslTimestampBoundsExtractor.extractTimestampBounds(plain, now, BoundSemantics.ZONED_RANGE_QUERY),
            equalTo(QueryDslTimestampBoundsExtractor.extractTimestampBounds(plain, now, BoundSemantics.RANGE_QUERY))
        );
    }

    /** A bound is exclusive when the range that sets it leaves it out, whatever the semantics that the dates are read with. */
    public void testExclusiveBounds() {
        LongSupplier now = () -> 0L;
        // Down to the millisecond, so that none of the semantics has anything to round
        String start = "2025-01-01T00:00:00.000Z";
        String later = "2025-01-01T12:00:00.000Z";
        String end = "2025-01-02T00:00:00.000Z";
        Instant startInstant = Instant.parse(start);
        Instant endInstant = Instant.parse(end);
        for (BoundSemantics semantics : BoundSemantics.values()) {
            assertThat(
                QueryDslTimestampBoundsExtractor.extractTimestampBounds(range().gte(start).lte(end), now, semantics),
                equalTo(new TimestampBounds(startInstant, endInstant, false, false))
            );
            assertThat(
                QueryDslTimestampBoundsExtractor.extractTimestampBounds(range().gt(start).lte(end), now, semantics),
                equalTo(new TimestampBounds(startInstant, endInstant, true, false))
            );
            assertThat(
                QueryDslTimestampBoundsExtractor.extractTimestampBounds(range().gte(start).lt(end), now, semantics),
                equalTo(new TimestampBounds(startInstant, endInstant, false, true))
            );
            // Of two ranges with the same bound, the one that leaves it out decides, in either order
            assertThat(
                QueryDslTimestampBoundsExtractor.extractTimestampBounds(
                    new BoolQueryBuilder().filter(range().gt(start).lte(end)).filter(range().gte(start).lt(end)),
                    now,
                    semantics
                ),
                equalTo(new TimestampBounds(startInstant, endInstant, true, true))
            );
            assertThat(
                QueryDslTimestampBoundsExtractor.extractTimestampBounds(
                    new BoolQueryBuilder().filter(range().gte(start).lt(end)).filter(range().gt(start).lte(end)),
                    now,
                    semantics
                ),
                equalTo(new TimestampBounds(startInstant, endInstant, true, true))
            );
            // With different bounds, the narrower one does
            assertThat(
                QueryDslTimestampBoundsExtractor.extractTimestampBounds(
                    new BoolQueryBuilder().filter(range().gt(start).lt(end)).filter(range().gte(later).lte(end)),
                    now,
                    semantics
                ),
                equalTo(new TimestampBounds(Instant.parse(later), endInstant, false, true))
            );
            assertThat(
                QueryDslTimestampBoundsExtractor.extractTimestampBounds(
                    new BoolQueryBuilder().filter(range().gte(start).lte(end)).filter(range().gt(later).lt(end)),
                    now,
                    semantics
                ),
                equalTo(new TimestampBounds(Instant.parse(later), endInstant, true, true))
            );
        }
    }

    private static RangeQueryBuilder range() {
        return new RangeQueryBuilder("@timestamp");
    }

    public void testExtractTimestampBoundsReturnsNullForUnparseableValue() {
        var filter = new RangeQueryBuilder("@timestamp").format("strict_date_optional_time").gte("not-a-date").lte("also-not-a-date");

        assertThat(QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter), nullValue());
    }

    public void testExtractTimestampBoundsDateMathWithoutNowSupplierReturnsNull() {
        var filter = new RangeQueryBuilder("@timestamp").gte("now-15m").lte("now");

        // Without a nowSupplier, date math with "now" returns null
        assertThat(QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter), nullValue());
    }

    /**
     * RANGE_QUERY listing bounds contain the translator's closed {@code MV_IN_RANGE} interval, or the extractor
     * returns null when the translator drops the clause. Listing may be slightly wider (exclusive DSL is injected
     * as closed GTE/LTE); it must never be tighter.
     */
    public void testRangeQueryBoundsContainTranslatorOrNullWhenDropped() {
        Instant now = Instant.parse("2020-06-15T12:00:00Z");
        LongSupplier nowSupplier = now::toEpochMilli;
        Configuration config = new ConfigurationBuilder(EsqlTestUtils.TEST_CFG).now(now).build();
        Function<String, Expression> binder = name -> "@timestamp".equals(name)
            ? new ReferenceAttribute(Source.EMPTY, "@timestamp", DataType.DATETIME)
            : Literal.NULL;
        Set<String> fields = Set.of("@timestamp");

        record Case(String name, QueryBuilder filter) {}
        List<Case> cases = List.of(
            new Case("coarse round", new RangeQueryBuilder("@timestamp").gte("2020-06-15").lte("2020-06-16")),
            new Case("now", new RangeQueryBuilder("@timestamp").gte("now-15m").lte("now")),
            new Case("now/d", new RangeQueryBuilder("@timestamp").gte("now/d").lte("now/d")),
            new Case("exclusive", new RangeQueryBuilder("@timestamp").gt("2020-06-15T00:00:00.000Z").lt("2020-06-15T01:00:00.000Z")),
            new Case("coarse exclusive", new RangeQueryBuilder("@timestamp").gt("2020-06-15").lt("2020-06-17")),
            new Case(
                "format",
                new RangeQueryBuilder("@timestamp").format("strict_date_optional_time")
                    .gte("2024-06-15T00:00:00Z")
                    .lte("2024-06-15T01:00:00Z")
            ),
            new Case(
                "time_zone",
                new RangeQueryBuilder("@timestamp").timeZone("+02:00").gte("2025-01-01T00:00:00").lt("2025-01-02T00:00:00")
            ),
            new Case(
                "epoch_second",
                new RangeQueryBuilder("@timestamp").format("epoch_second").gte(EPOCH_SECOND_2024_06_15).lte(EPOCH_SECOND_2024_06_16)
            ),
            new Case("numeric no format", new RangeQueryBuilder("@timestamp").gte(2024L).lte(2025L)),
            new Case(
                "partial bool",
                new BoolQueryBuilder().filter(new RangeQueryBuilder("@timestamp").gte("2020-06-15").lte("2020-06-16"))
                    .filter(new RangeQueryBuilder("@timestamp").timeZone("+02:00").gte("2020-06-15").lte("2020-06-16"))
            )
        );
        for (Case c : cases) {
            TimestampBounds listing = QueryDslTimestampBoundsExtractor.extractTimestampBounds(
                c.filter(),
                nowSupplier,
                BoundSemantics.RANGE_QUERY
            );
            QueryDslTranslator.TranslationResult translated = new QueryDslTranslator(binder, fields, config, TransportVersion.current())
                .translate(c.filter());
            MvInRange appliedRange = timestampInRange(translated.applied());
            if (appliedRange == null) {
                assertThat(c.name(), listing, nullValue());
                continue;
            }
            long lo = (Long) ((Literal) appliedRange.lower()).value();
            long hi = (Long) ((Literal) appliedRange.upper()).value();
            assertThat(c.name(), listing, notNullValue());
            assertThat(c.name() + " lo", listing.start().toEpochMilli(), lessThanOrEqualTo(lo));
            assertThat(c.name() + " hi", listing.end().toEpochMilli(), greaterThanOrEqualTo(hi));
        }
    }

    public void testRangeQueryNumericEpochSecondIs2024Not1970() {
        var filter = new RangeQueryBuilder("@timestamp").format("epoch_second").gte(EPOCH_SECOND_2024_06_15).lte(EPOCH_SECOND_2024_06_16);
        TimestampBounds bounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter, null, BoundSemantics.RANGE_QUERY);
        assertThat(bounds, notNullValue());
        assertThat(bounds.start(), equalTo(Instant.parse("2024-06-15T00:00:00Z")));
        // lte rounds up through the last nano of that second — 1718496000 as millis would be 1970-01-20.
        assertThat(bounds.end(), equalTo(Instant.parse("2024-06-16T00:00:00.999999999Z")));
    }

    public void testRangeQueryNumericWithoutFormatIsEpochMillisNotYear() {
        var filter = new RangeQueryBuilder("@timestamp").gte(2024L).lte(2025L);
        TimestampBounds listing = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter, null, BoundSemantics.RANGE_QUERY);
        TimestampBounds legacy = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter);
        assertThat(listing, notNullValue());
        assertThat(legacy, notNullValue());
        assertThat(listing.start(), equalTo(Instant.ofEpochMilli(2024)));
        assertThat(listing.end(), equalTo(Instant.ofEpochMilli(2025)));
        assertThat(legacy.start(), equalTo(Instant.parse("2024-01-01T00:00:00Z")));
    }

    public void testRangeQueryCoarseLteRoundsUpUnlikeLegacy() {
        var filter = new RangeQueryBuilder("@timestamp").gte("2020-06-15").lte("2020-06-15");
        TimestampBounds legacy = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter);
        TimestampBounds listing = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter, null, BoundSemantics.RANGE_QUERY);
        assertThat(legacy, notNullValue());
        assertThat(listing, notNullValue());
        assertThat(legacy.start(), equalTo(Instant.parse("2020-06-15T00:00:00Z")));
        assertThat(legacy.end(), equalTo(Instant.parse("2020-06-15T00:00:00Z")));
        assertThat(listing.start(), equalTo(Instant.parse("2020-06-15T00:00:00Z")));
        assertThat(listing.end(), equalTo(Instant.parse("2020-06-15T23:59:59.999999999Z")));
    }

    public void testRangeQueryCoarseGtRoundsUpUnlikeLegacy() {
        var filter = new RangeQueryBuilder("@timestamp").gt("2020-06-15").lt("2020-06-17");
        TimestampBounds legacy = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter);
        TimestampBounds listing = QueryDslTimestampBoundsExtractor.extractTimestampBounds(filter, null, BoundSemantics.RANGE_QUERY);
        assertThat(legacy, notNullValue());
        assertThat(listing, notNullValue());
        assertThat(legacy.start(), equalTo(Instant.parse("2020-06-15T00:00:00Z")));
        assertThat(listing.start(), equalTo(Instant.parse("2020-06-15T23:59:59.999999999Z")));
    }

    @Nullable
    private static MvInRange timestampInRange(Expression applied) {
        return switch (applied) {
            case MvInRange range -> range;
            case And and -> {
                MvInRange left = timestampInRange(and.left());
                yield left != null ? left : timestampInRange(and.right());
            }
            default -> null;
        };
    }

}
