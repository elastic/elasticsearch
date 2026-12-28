/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.filter2.predicate.Operators;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.expression.function.scalar.ip.CIDRMatch;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvContains;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvGreater;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvLess;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Concat;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Contains;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.EndsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.Range;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;

import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.instanceOf;

public class ParquetFilterPushdownSupportTests extends ESTestCase {

    private final ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();

    // --- Equality tests ---

    public void testEqualsIntegerPushed() {
        Attribute col = attr("salary", DataType.INTEGER);
        Expression filter = new Equals(Source.EMPTY, col, intLit(50000), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertThat(result.pushedFilter(), instanceOf(ParquetPushedExpressions.class));
        assertTrue(result.remainder().isEmpty());
    }

    public void testEqualsLongPushed() {
        Attribute col = attr("id", DataType.LONG);
        Expression filter = new Equals(Source.EMPTY, col, longLit(123456789L), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertTrue(result.remainder().isEmpty());
    }

    public void testEqualsDoublePushed() {
        Attribute col = attr("price", DataType.DOUBLE);
        Expression filter = new Equals(Source.EMPTY, col, doubleLit(99.99), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testEqualsKeywordPushed() {
        Attribute col = attr("name", DataType.KEYWORD);
        Expression filter = new Equals(Source.EMPTY, col, keywordLit("alice"), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testEqualsBooleanPushed() {
        Attribute col = attr("active", DataType.BOOLEAN);
        Expression filter = new Equals(Source.EMPTY, col, boolLit(true), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testEqualsNullNotPushed() {
        Attribute col = attr("salary", DataType.INTEGER);
        Expression filter = new Equals(Source.EMPTY, col, new Literal(Source.EMPTY, null, DataType.INTEGER), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertFalse(result.hasPushedFilter());
    }

    // --- NotEquals tests ---

    public void testNotEqualsIntegerPushed() {
        Attribute col = attr("salary", DataType.INTEGER);
        Expression filter = new NotEquals(Source.EMPTY, col, intLit(50000), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertTrue(result.remainder().isEmpty());
    }

    public void testNotEqualsLongPushed() {
        Attribute col = attr("id", DataType.LONG);
        Expression filter = new NotEquals(Source.EMPTY, col, longLit(999L), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testNotEqualsDoublePushed() {
        Attribute col = attr("price", DataType.DOUBLE);
        Expression filter = new NotEquals(Source.EMPTY, col, doubleLit(0.0), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testNotEqualsKeywordPushed() {
        Attribute col = attr("name", DataType.KEYWORD);
        Expression filter = new NotEquals(Source.EMPTY, col, keywordLit("deleted"), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testNotEqualsBooleanPushed() {
        Attribute col = attr("active", DataType.BOOLEAN);
        Expression filter = new NotEquals(Source.EMPTY, col, boolLit(false), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testNotEqualsNullNotPushed() {
        Attribute col = attr("salary", DataType.INTEGER);
        Expression filter = new NotEquals(Source.EMPTY, col, new Literal(Source.EMPTY, null, DataType.INTEGER), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertFalse(result.hasPushedFilter());
    }

    // --- IsNull / IsNotNull tests ---

    public void testIsNullPushed() {
        Attribute col = attr("name", DataType.KEYWORD);
        Expression filter = new IsNull(Source.EMPTY, col);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(1, result.remainder().size());
    }

    public void testIsNullIntegerPushed() {
        Attribute col = attr("salary", DataType.INTEGER);
        Expression filter = new IsNull(Source.EMPTY, col);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testIsNotNullPushed() {
        Attribute col = attr("name", DataType.KEYWORD);
        Expression filter = new IsNotNull(Source.EMPTY, col);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(1, result.remainder().size());
    }

    public void testIsNotNullDoublePushed() {
        Attribute col = attr("price", DataType.DOUBLE);
        Expression filter = new IsNotNull(Source.EMPTY, col);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testIsNullUnsupportedTypeNotPushed() {
        Attribute col = attr("loc", DataType.GEO_POINT);
        Expression filter = new IsNull(Source.EMPTY, col);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertFalse(result.hasPushedFilter());
    }

    // --- Range tests ---

    public void testRangePushedInclusiveBoth() {
        Attribute col = attr("age", DataType.INTEGER);
        Expression filter = new Range(Source.EMPTY, col, intLit(18), true, intLit(65), true, ZoneOffset.UTC);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(1, result.remainder().size());
    }

    public void testRangePushedExclusiveBoth() {
        Attribute col = attr("price", DataType.DOUBLE);
        Expression filter = new Range(Source.EMPTY, col, doubleLit(0.0), false, doubleLit(100.0), false, ZoneOffset.UTC);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testRangePushedMixedBounds() {
        Attribute col = attr("salary", DataType.LONG);
        Expression filter = new Range(Source.EMPTY, col, longLit(30000L), true, longLit(100000L), false, ZoneOffset.UTC);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testRangeKeywordPushed() {
        Attribute col = attr("name", DataType.KEYWORD);
        Expression filter = new Range(Source.EMPTY, col, keywordLit("a"), true, keywordLit("z"), true, ZoneOffset.UTC);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testRangeUnsupportedTypeNotPushed() {
        Attribute col = attr("loc", DataType.GEO_POINT);
        Literal lower = new Literal(Source.EMPTY, new BytesRef("point1"), DataType.GEO_POINT);
        Literal upper = new Literal(Source.EMPTY, new BytesRef("point2"), DataType.GEO_POINT);
        Expression filter = new Range(Source.EMPTY, col, lower, true, upper, true, ZoneOffset.UTC);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertFalse(result.hasPushedFilter());
    }

    // --- Comparison tests (GT, GTE, LT, LTE) ---

    public void testGreaterThanPushed() {
        Attribute col = attr("age", DataType.INTEGER);
        Expression filter = new GreaterThan(Source.EMPTY, col, intLit(25), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertTrue(result.remainder().isEmpty());
    }

    public void testLessThanPushed() {
        Attribute col = attr("age", DataType.INTEGER);
        Expression filter = new LessThan(Source.EMPTY, col, intLit(65), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testGreaterThanOrEqualPushed() {
        Attribute col = attr("salary", DataType.LONG);
        Expression filter = new GreaterThanOrEqual(Source.EMPTY, col, longLit(50000L), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testLessThanOrEqualPushed() {
        Attribute col = attr("salary", DataType.LONG);
        Expression filter = new LessThanOrEqual(Source.EMPTY, col, longLit(100000L), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    // --- IN list tests ---

    public void testInListPushed() {
        Attribute col = attr("dept", DataType.KEYWORD);
        Expression filter = new In(Source.EMPTY, col, List.of(keywordLit("eng"), keywordLit("sales"), keywordLit("hr")));

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertTrue(result.remainder().isEmpty());
    }

    public void testInListIntegerPushed() {
        Attribute col = attr("status", DataType.INTEGER);
        Expression filter = new In(Source.EMPTY, col, List.of(intLit(1), intLit(2), intLit(3)));

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    // --- And tests ---

    public void testAndPushed() {
        Attribute salary = attr("salary", DataType.LONG);
        Attribute age = attr("age", DataType.INTEGER);
        Expression left = new GreaterThan(Source.EMPTY, salary, longLit(50000L), null);
        Expression right = new LessThan(Source.EMPTY, age, intLit(65), null);
        Expression filter = new And(Source.EMPTY, left, right);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertTrue(result.remainder().isEmpty());
    }

    public void testAndPartialPushdown() {
        Attribute salary = attr("salary", DataType.LONG);
        Attribute loc = attr("loc", DataType.GEO_POINT);
        Expression supported = new GreaterThan(Source.EMPTY, salary, longLit(50000L), null);
        Expression unsupported = new Equals(Source.EMPTY, loc, new Literal(Source.EMPTY, new BytesRef("point"), DataType.GEO_POINT), null);
        Expression filter = new And(Source.EMPTY, supported, unsupported);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(1, result.remainder().size());
    }

    public void testAndBothUnsupportedNotPushed() {
        Attribute loc1 = attr("loc1", DataType.GEO_POINT);
        Attribute loc2 = attr("loc2", DataType.GEO_POINT);
        Expression left = new Equals(Source.EMPTY, loc1, new Literal(Source.EMPTY, new BytesRef("p1"), DataType.GEO_POINT), null);
        Expression right = new Equals(Source.EMPTY, loc2, new Literal(Source.EMPTY, new BytesRef("p2"), DataType.GEO_POINT), null);
        Expression filter = new And(Source.EMPTY, left, right);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertFalse(result.hasPushedFilter());
    }

    // --- Or tests ---

    public void testOrPushed() {
        Attribute col = attr("status", DataType.INTEGER);
        Expression left = new Equals(Source.EMPTY, col, intLit(1), null);
        Expression right = new Equals(Source.EMPTY, col, intLit(2), null);
        Expression filter = new Or(Source.EMPTY, left, right);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(1, result.remainder().size());
    }

    public void testOrWithUnsupportedSideNotPushed() {
        Attribute salary = attr("salary", DataType.LONG);
        Attribute loc = attr("loc", DataType.GEO_POINT);
        Expression supported = new GreaterThan(Source.EMPTY, salary, longLit(50000L), null);
        Expression unsupported = new Equals(Source.EMPTY, loc, new Literal(Source.EMPTY, new BytesRef("point"), DataType.GEO_POINT), null);
        Expression filter = new Or(Source.EMPTY, supported, unsupported);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertFalse(result.hasPushedFilter());
    }

    // --- Not tests ---

    public void testNotPushed() {
        Attribute col = attr("active", DataType.BOOLEAN);
        Expression inner = new Equals(Source.EMPTY, col, boolLit(true), null);
        Expression filter = new Not(Source.EMPTY, inner);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertTrue(result.remainder().isEmpty());
    }

    public void testNotWithUnsupportedInnerNotPushed() {
        Attribute loc = attr("loc", DataType.GEO_POINT);
        Expression inner = new Equals(Source.EMPTY, loc, new Literal(Source.EMPTY, new BytesRef("point"), DataType.GEO_POINT), null);
        Expression filter = new Not(Source.EMPTY, inner);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertFalse(result.hasPushedFilter());
    }

    // --- DATETIME pushdown tests ---

    public void testDatetimeEqualsPushed() {
        Attribute col = attr("ts", DataType.DATETIME);
        Expression filter = new Equals(Source.EMPTY, col, datetimeLit(1234567890L), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertThat(result.pushedFilter(), instanceOf(ParquetPushedExpressions.class));
        assertTrue(result.remainder().isEmpty());
    }

    public void testDatetimeRangePushed() {
        Attribute col = attr("ts", DataType.DATETIME);
        Expression filter = new Range(Source.EMPTY, col, datetimeLit(1000L), true, datetimeLit(2000L), true, ZoneOffset.UTC);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(1, result.remainder().size());
    }

    public void testDatetimeGreaterThanPushed() {
        Attribute col = attr("ts", DataType.DATETIME);
        Expression filter = new GreaterThan(Source.EMPTY, col, datetimeLit(1700000000000L), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testDatetimeIsNullPushed() {
        Attribute col = attr("ts", DataType.DATETIME);
        Expression filter = new IsNull(Source.EMPTY, col);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testDatetimeInListPushed() {
        Attribute col = attr("ts", DataType.DATETIME);
        Expression filter = new In(Source.EMPTY, col, List.of(datetimeLit(1000L), datetimeLit(2000L), datetimeLit(3000L)));

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    public void testDatetimeAndLongBothPushed() {
        Attribute salary = attr("salary", DataType.LONG);
        Attribute ts = attr("ts", DataType.DATETIME);
        Expression left = new GreaterThan(Source.EMPTY, salary, longLit(50000L), null);
        Expression right = new Equals(Source.EMPTY, ts, datetimeLit(1234567890L), null);
        Expression filter = new And(Source.EMPTY, left, right);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertTrue(result.remainder().isEmpty());
    }

    public void testDatetimeOrIntegerBothPushed() {
        Attribute ts = attr("ts", DataType.DATETIME);
        Attribute status = attr("status", DataType.INTEGER);
        Expression left = new GreaterThan(Source.EMPTY, ts, datetimeLit(1000L), null);
        Expression right = new Equals(Source.EMPTY, status, intLit(1), null);
        Expression filter = new Or(Source.EMPTY, left, right);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
    }

    // --- Mixed filters ---

    public void testMixedFiltersSplitCorrectly() {
        Attribute salary = attr("salary", DataType.LONG);
        Attribute name = attr("name", DataType.KEYWORD);
        Attribute ts = attr("ts", DataType.DATETIME);

        Expression eq = new Equals(Source.EMPTY, name, keywordLit("alice"), null);
        Expression gt = new GreaterThan(Source.EMPTY, salary, longLit(50000L), null);
        Expression tsFilter = new Equals(Source.EMPTY, ts, datetimeLit(1234567890L), null);
        Expression range = new Range(Source.EMPTY, salary, longLit(0L), true, longLit(100000L), true, ZoneOffset.UTC);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(eq, gt, tsFilter, range));

        assertTrue(result.hasPushedFilter());
        assertEquals(4, result.pushedExpressions().size());
        assertEquals(List.of(range), result.remainder());
    }

    public void testMultiplePredicatesCombined() {
        Attribute salary = attr("salary", DataType.LONG);
        Attribute age = attr("age", DataType.INTEGER);

        Expression eq = new Equals(Source.EMPTY, salary, longLit(50000L), null);
        Expression gt = new GreaterThan(Source.EMPTY, age, intLit(25), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(eq, gt));

        assertTrue(result.hasPushedFilter());
        assertTrue(result.remainder().isEmpty());
    }

    public void testNoTranslatableExpressions() {
        Attribute loc = attr("loc", DataType.GEO_POINT);
        Expression filter = new Equals(Source.EMPTY, loc, new Literal(Source.EMPTY, new BytesRef("point"), DataType.GEO_POINT), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertFalse(result.hasPushedFilter());
        assertEquals(1, result.remainder().size());
    }

    // --- canPush tests ---

    public void testCanPushReturnsRecheckForSupported() {
        Attribute col = attr("salary", DataType.INTEGER);
        Expression eq = new Equals(Source.EMPTY, col, intLit(50000), null);
        Expression range = new Range(Source.EMPTY, col, intLit(0), true, intLit(50000), true, ZoneOffset.UTC);

        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(eq));
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(range));
    }

    public void testCanPushReturnsNoForUnsupported() {
        Attribute col = attr("loc", DataType.GEO_POINT);
        Expression filter = new Equals(Source.EMPTY, col, new Literal(Source.EMPTY, new BytesRef("point"), DataType.GEO_POINT), null);

        assertEquals(FilterPushdownSupport.Pushability.NO, support.canPush(filter));
    }

    // --- canConvert tests ---

    public void testCanConvertDatetime() {
        Attribute col = attr("ts", DataType.DATETIME);
        Expression filter = new Equals(Source.EMPTY, col, datetimeLit(1234567890L), null);

        assertTrue(ParquetFilterPushdownSupport.canConvert(filter));
    }

    public void testCanConvertNotEquals() {
        Attribute col = attr("salary", DataType.INTEGER);
        Expression filter = new NotEquals(Source.EMPTY, col, intLit(0), null);

        assertTrue(ParquetFilterPushdownSupport.canConvert(filter));
    }

    public void testCanConvertIsNull() {
        Attribute col = attr("name", DataType.KEYWORD);
        Expression filter = new IsNull(Source.EMPTY, col);

        assertTrue(ParquetFilterPushdownSupport.canConvert(filter));
    }

    public void testCanConvertIsNotNull() {
        Attribute col = attr("name", DataType.KEYWORD);
        Expression filter = new IsNotNull(Source.EMPTY, col);

        assertTrue(ParquetFilterPushdownSupport.canConvert(filter));
    }

    public void testCanConvertRange() {
        Attribute col = attr("age", DataType.INTEGER);
        Expression filter = new Range(Source.EMPTY, col, intLit(18), true, intLit(65), true, ZoneOffset.UTC);

        assertTrue(ParquetFilterPushdownSupport.canConvert(filter));
    }

    public void testCanConvertAndPartial() {
        Attribute salary = attr("salary", DataType.LONG);
        Attribute loc = attr("loc", DataType.GEO_POINT);
        Expression supported = new Equals(Source.EMPTY, salary, longLit(50000L), null);
        Expression unsupported = new Equals(Source.EMPTY, loc, new Literal(Source.EMPTY, new BytesRef("point"), DataType.GEO_POINT), null);

        assertTrue(ParquetFilterPushdownSupport.canConvert(new And(Source.EMPTY, supported, unsupported)));
    }

    public void testCanConvertOrRequiresBothSides() {
        Attribute salary = attr("salary", DataType.LONG);
        Attribute loc = attr("loc", DataType.GEO_POINT);
        Expression supported = new Equals(Source.EMPTY, salary, longLit(50000L), null);
        Expression unsupported = new Equals(Source.EMPTY, loc, new Literal(Source.EMPTY, new BytesRef("point"), DataType.GEO_POINT), null);

        assertFalse(ParquetFilterPushdownSupport.canConvert(new Or(Source.EMPTY, supported, unsupported)));
    }

    public void testCanConvertNot() {
        Attribute col = attr("active", DataType.BOOLEAN);
        Expression inner = new Equals(Source.EMPTY, col, boolLit(true), null);

        assertTrue(ParquetFilterPushdownSupport.canConvert(new Not(Source.EMPTY, inner)));
    }

    public void testCanConvertNotWithUnsupportedInner() {
        Attribute loc = attr("loc", DataType.GEO_POINT);
        Expression inner = new Equals(Source.EMPTY, loc, new Literal(Source.EMPTY, new BytesRef("point"), DataType.GEO_POINT), null);

        assertFalse(ParquetFilterPushdownSupport.canConvert(new Not(Source.EMPTY, inner)));
    }

    public void testBooleanOrderedComparisonNotConvertible() {
        Attribute col = attr("active", DataType.BOOLEAN);
        assertFalse(ParquetFilterPushdownSupport.canConvert(new GreaterThan(Source.EMPTY, col, boolLit(false), null)));
        assertFalse(ParquetFilterPushdownSupport.canConvert(new LessThan(Source.EMPTY, col, boolLit(true), null)));
    }

    public void testBooleanRangeNotConvertible() {
        Attribute col = attr("active", DataType.BOOLEAN);
        Expression filter = new Range(Source.EMPTY, col, boolLit(false), true, boolLit(true), true, ZoneOffset.UTC);

        assertFalse(ParquetFilterPushdownSupport.canConvert(filter));
    }

    // --- StartsWith tests ---

    public void testStartsWithKeywordPushedAsYes() {
        Attribute col = attr("name", DataType.KEYWORD);
        Expression filter = new StartsWith(Source.EMPTY, col, keywordLit("alice"));

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
        assertEquals("StartsWith must be dropped from the remainder under YES", 0, result.remainder().size());
    }

    public void testStartsWithNegatedPushedAsYes() {
        Attribute col = attr("name", DataType.KEYWORD);
        Expression sw = new StartsWith(Source.EMPTY, col, keywordLit("alice"));
        Expression filter = new Not(Source.EMPTY, sw);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
        assertEquals(0, result.remainder().size());
    }

    public void testStartsWithNonKeywordNotPushed() {
        Attribute col = attr("age", DataType.INTEGER);
        Expression filter = new StartsWith(Source.EMPTY, col, intLit(10));

        assertFalse(ParquetFilterPushdownSupport.canConvert(filter));
    }

    public void testStartsWithNonFoldableNotPushed() {
        Attribute col = attr("name", DataType.KEYWORD);
        Attribute prefix = attr("prefix", DataType.KEYWORD);
        Expression filter = new StartsWith(Source.EMPTY, col, prefix);

        assertFalse(ParquetFilterPushdownSupport.canConvert(filter));
    }

    public void testStartsWithNullPrefixNotPushed() {
        Attribute col = attr("name", DataType.KEYWORD);
        Expression filter = new StartsWith(Source.EMPTY, col, new Literal(Source.EMPTY, null, DataType.KEYWORD));

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertFalse(result.hasPushedFilter());
    }

    public void testStartsWithCombinedWithEquals() {
        Attribute name = attr("name", DataType.KEYWORD);
        Attribute age = attr("age", DataType.INTEGER);
        Expression sw = new StartsWith(Source.EMPTY, name, keywordLit("alice"));
        Expression eq = new Equals(Source.EMPTY, age, intLit(30), null);
        Expression filter = new And(Source.EMPTY, sw, eq);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
        assertTrue(result.remainder().isEmpty());

        Attribute status = attr("status", DataType.UNSIGNED_LONG);
        Expression ulEq = new Equals(Source.EMPTY, status, new Literal(Source.EMPTY, 200L, DataType.UNSIGNED_LONG), null);
        FilterPushdownSupport.PushdownResult recheckResult = support.pushFilters(List.of(new And(Source.EMPTY, sw, ulEq)));
        assertTrue(recheckResult.hasPushedFilter());
        assertEquals(1, recheckResult.remainder().size());
    }

    public void testStartsWithInOr() {
        Attribute col = attr("name", DataType.KEYWORD);
        Expression sw = new StartsWith(Source.EMPTY, col, keywordLit("a"));
        Expression eq = new Equals(Source.EMPTY, col, keywordLit("z"), null);
        Expression filter = new Or(Source.EMPTY, sw, eq);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(1, result.remainder().size());
    }

    // --- WildcardLike (LIKE) tests ---

    public void testWildcardLikeKeywordPushedAsYes() {
        Attribute col = attr("url", DataType.KEYWORD);
        Expression filter = new WildcardLike(Source.EMPTY, col, new WildcardPattern("*google*"));

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertThat(result.pushedFilter(), instanceOf(ParquetPushedExpressions.class));
        // YES semantics: the late-mat evaluator is TVL-correct for WildcardLike (nulls already
        // map to bit 0, and Not(WildcardLike) AND-s out the null mask before negation), so the
        // FilterExec re-check is unnecessary. Keeping it would double the per-row LIKE cost on
        // every surviving row — the entire motivation for switching this conjunct off RECHECK.
        assertEquals("WildcardLike must be dropped from the remainder under YES", 0, result.remainder().size());
    }

    public void testWildcardLikeCaseInsensitivePushedAsYes() {
        Attribute col = attr("url", DataType.KEYWORD);
        Expression filter = new WildcardLike(Source.EMPTY, col, new WildcardPattern("*Google*"), true);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(0, result.remainder().size());
    }

    public void testWildcardLikeNonKeywordNotPushed() {
        Attribute col = attr("loc", DataType.GEO_POINT);
        Expression filter = new WildcardLike(Source.EMPTY, col, new WildcardPattern("*"));

        assertFalse(ParquetFilterPushdownSupport.canConvert(filter));
    }

    public void testWildcardLikeMatchAllPattern() {
        // LIKE "*" is still convertible — evaluation has a fast path that returns all non-null rows
        // without invoking the automaton runner.
        Attribute col = attr("name", DataType.KEYWORD);
        Expression filter = new WildcardLike(Source.EMPTY, col, new WildcardPattern("*"));

        assertTrue(ParquetFilterPushdownSupport.canConvert(filter));
    }

    public void testWildcardLikeCanPushReturnsYes() {
        Attribute col = attr("url", DataType.KEYWORD);
        Expression filter = new WildcardLike(Source.EMPTY, col, new WildcardPattern("*google*"));

        // The bare LIKE is fully evaluable by the late-mat evaluator (two-valued mask is
        // TVL-correct because null rows already map to bit 0); FilterExec is not needed.
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
    }

    public void testWildcardLikeCombinedWithEqualsKeepsEqualsInRemainder() {
        Attribute url = attr("url", DataType.KEYWORD);
        Attribute searchPhrase = attr("searchPhrase", DataType.KEYWORD);
        Attribute status = attr("status", DataType.UNSIGNED_LONG);
        Expression like = new WildcardLike(Source.EMPTY, url, new WildcardPattern("*google*"));
        Expression neq = new NotEquals(Source.EMPTY, searchPhrase, keywordLit(""), null);
        // Both LIKE and != on KEYWORD are YES, so And(like, neq) pushes as YES with empty remainder.
        Expression yesAnd = new And(Source.EMPTY, like, neq);
        FilterPushdownSupport.PushdownResult yesResult = support.pushFilters(List.of(yesAnd));
        assertTrue(yesResult.hasPushedFilter());
        assertTrue(yesResult.remainder().isEmpty());

        // A single AND conjunct with one YES (LIKE) and one RECHECK (UNSIGNED_LONG ==) leaf stays RECHECK.
        Expression ulEq = new Equals(Source.EMPTY, status, new Literal(Source.EMPTY, 200L, DataType.UNSIGNED_LONG), null);
        Expression mixedAnd = new And(Source.EMPTY, like, ulEq);
        FilterPushdownSupport.PushdownResult mixedResult = support.pushFilters(List.of(mixedAnd));
        assertTrue(mixedResult.hasPushedFilter());
        assertEquals(1, mixedResult.remainder().size());
    }

    /**
     * Regression test for the trivially-passes shortcut leak (companion of
     * {@code OptimizedFilteredReaderTests.testPushedExpressionsLikeWithStatsTrivialEqDoesNotLeak}).
     *
     * <p>Exercises decomposed {@code [YES, RECHECK]} conjuncts handed to {@code pushFilters}:
     * {@code LIKE} pushes as {@code YES} (dropped from {@code FilterExec}), while a {@code RECHECK}
     * conjunct ({@code status} as {@code UNSIGNED_LONG} or {@code Range}) remains in
     * {@code FilterExec}. For any row group whose stats prove the {@code RECHECK} predicate, the
     * shortcut in {@code OptimizedParquetColumnIterator} must still run late-mat for the
     * {@code YES} conjunct because nothing else will.
     */
    public void testWildcardLikeAsSeparateConjunctWithEqualsRecheckedOnly() {
        Attribute url = attr("url", DataType.KEYWORD);
        Attribute status = attr("status", DataType.LONG);
        Attribute statusUl = attr("status_ul", DataType.UNSIGNED_LONG);
        Expression like = new WildcardLike(Source.EMPTY, url, new WildcardPattern("*google*"));
        Expression statusEq = new Equals(Source.EMPTY, status, longLit(200L), null);
        Expression statusUlEq = new Equals(Source.EMPTY, statusUl, new Literal(Source.EMPTY, 200L, DataType.UNSIGNED_LONG), null);

        // splitAnd in PushFiltersToSource hands us the decomposed conjuncts independently.
        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(like, statusEq, statusUlEq));

        assertTrue(result.hasPushedFilter());
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(like));
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(statusEq));
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(statusUlEq));
        assertEquals("Only RECHECK conjunct remains in remainder", List.of(statusUlEq), result.remainder());
    }

    public void testWildcardLikeAndWildcardLikePushedAsYes() {
        // Two LIKE conjuncts in a single AND — both arms YES-eligible, so the combined
        // expression is YES and the conjunct is dropped from the remainder.
        Attribute url = attr("url", DataType.KEYWORD);
        Attribute title = attr("title", DataType.KEYWORD);
        Expression likeUrl = new WildcardLike(Source.EMPTY, url, new WildcardPattern("*google*"));
        Expression likeTitle = new WildcardLike(Source.EMPTY, title, new WildcardPattern("*Google*"), true);
        Expression filter = new And(Source.EMPTY, likeUrl, likeTitle);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
        assertEquals(0, result.remainder().size());
    }

    public void testNotOverAndOfWildcardLikesIsRecheck() {
        // Regression: NOT (LIKE AND LIKE) must NOT be YES. The evaluator's generic Not branch
        // would compute ~(m1 & m2), which is not SQL NOT(a AND b) under TVL — e.g. row with
        // a=NULL, b=match: (NULL AND TRUE)=UNKNOWN, must NOT survive NOT(...), but the bitwise
        // path gives ~(0 & 1) = ~0 = 1 → row incorrectly survives. Only Not(WildcardLike) has
        // a TVL-aware special case in evaluateExpression; anything else under Not stays RECHECK
        // so FilterExec can fix the null handling.
        Attribute url = attr("url", DataType.KEYWORD);
        Attribute title = attr("title", DataType.KEYWORD);
        Expression likeUrl = new WildcardLike(Source.EMPTY, url, new WildcardPattern("*google*"));
        Expression likeTitle = new WildcardLike(Source.EMPTY, title, new WildcardPattern("*Google*"));
        Expression notAnd = new Not(Source.EMPTY, new And(Source.EMPTY, likeUrl, likeTitle));

        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(notAnd));

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(notAnd));
        assertTrue(result.hasPushedFilter());
        assertEquals("RECHECK keeps the conjunct in remainder so FilterExec re-applies", 1, result.remainder().size());
    }

    public void testNotOverNotOfWildcardLikeIsRecheck() {
        // NOT (NOT (col LIKE p)) is logically equivalent to col LIKE p but goes through the
        // generic Not branch (the special case only fires for the immediate Not(WildcardLike)
        // shape). Stay RECHECK to keep FilterExec available; promoting to YES would need
        // either De Morgan / double-negation simplification or a deeper TVL-aware evaluator.
        Attribute url = attr("url", DataType.KEYWORD);
        Expression like = new WildcardLike(Source.EMPTY, url, new WildcardPattern("*google*"));
        Expression notNot = new Not(Source.EMPTY, new Not(Source.EMPTY, like));

        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(notNot));
    }

    public void testWildcardLikeNegatedPushedAsYes() {
        // NOT (URL LIKE "*google*"): YES is safe because evaluateExpression has a Not(WildcardLike)
        // special case that AND-s out the null mask before negation, restoring SQL three-valued
        // logic. Without that special case, dropping FilterExec would let null rows survive the
        // predicate (the generic two-valued negate flips null bits from 0 to 1).
        Attribute col = attr("url", DataType.KEYWORD);
        Expression like = new WildcardLike(Source.EMPTY, col, new WildcardPattern("*google*"));
        Expression filter = new Not(Source.EMPTY, like);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
        assertEquals(0, result.remainder().size());
    }

    // --- Contains tests ---

    public void testContainsKeywordPushedAsYes() {
        Attribute col = attr("url", DataType.KEYWORD);
        Expression filter = new Contains(Source.EMPTY, col, keywordLit("google"));

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
        assertEquals("Contains must be dropped from the remainder under YES", 0, result.remainder().size());
    }

    public void testContainsNegatedPushedAsYes() {
        Attribute col = attr("url", DataType.KEYWORD);
        Expression c = new Contains(Source.EMPTY, col, keywordLit("google"));
        Expression filter = new Not(Source.EMPTY, c);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
        assertEquals(0, result.remainder().size());
    }

    public void testContainsNonKeywordNotPushed() {
        Attribute col = attr("age", DataType.INTEGER);
        Expression filter = new Contains(Source.EMPTY, col, intLit(10));

        assertFalse(ParquetFilterPushdownSupport.canConvert(filter));
    }

    public void testContainsNonFoldableNotPushed() {
        // CONTAINS(field, other_field) — non-literal substring stays on FilterExec.
        Attribute col = attr("name", DataType.KEYWORD);
        Attribute other = attr("substring", DataType.KEYWORD);
        Expression filter = new Contains(Source.EMPTY, col, other);

        assertFalse(ParquetFilterPushdownSupport.canConvert(filter));
    }

    public void testContainsNullSubstrNotPushed() {
        Attribute col = attr("name", DataType.KEYWORD);
        Expression filter = new Contains(Source.EMPTY, col, new Literal(Source.EMPTY, null, DataType.KEYWORD));

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertFalse(result.hasPushedFilter());
    }

    public void testContainsOnVirtualAttributeIsNotPushed() {
        Attribute virtual = virtualAttr("_file.name", DataType.KEYWORD);
        Expression filter = new Contains(Source.EMPTY, virtual, keywordLit("foo"));
        assertEquals(FilterPushdownSupport.Pushability.NO, support.canPush(filter));
    }

    public void testContainsAndEqualsAsSeparateConjuncts() {
        Attribute url = attr("url", DataType.KEYWORD);
        Attribute status = attr("status", DataType.UNSIGNED_LONG);
        Expression c = new Contains(Source.EMPTY, url, keywordLit("google"));
        Expression statusEq = new Equals(Source.EMPTY, status, new Literal(Source.EMPTY, 200L, DataType.UNSIGNED_LONG), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(c, statusEq));

        assertTrue(result.hasPushedFilter());
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(c));
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(statusEq));
        assertEquals("Contains must be dropped from remainder; only RECHECK remains", 1, result.remainder().size());
        assertTrue("remainder must be the RECHECK conjunct", result.remainder().contains(statusEq));
        assertFalse("remainder must not contain the Contains conjunct", result.remainder().contains(c));
    }

    // --- EndsWith tests ---

    public void testEndsWithKeywordPushedAsYes() {
        Attribute col = attr("path", DataType.KEYWORD);
        Expression filter = new EndsWith(Source.EMPTY, col, keywordLit(".log"));

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
        assertEquals("EndsWith must be dropped from the remainder under YES", 0, result.remainder().size());
    }

    public void testEndsWithNegatedPushedAsYes() {
        Attribute col = attr("path", DataType.KEYWORD);
        Expression ew = new EndsWith(Source.EMPTY, col, keywordLit(".log"));
        Expression filter = new Not(Source.EMPTY, ew);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
        assertEquals(0, result.remainder().size());
    }

    public void testEndsWithNonKeywordNotPushed() {
        Attribute col = attr("age", DataType.INTEGER);
        Expression filter = new EndsWith(Source.EMPTY, col, intLit(10));

        assertFalse(ParquetFilterPushdownSupport.canConvert(filter));
    }

    public void testEndsWithNonFoldableNotPushed() {
        Attribute col = attr("name", DataType.KEYWORD);
        Attribute other = attr("suffix", DataType.KEYWORD);
        Expression filter = new EndsWith(Source.EMPTY, col, other);

        assertFalse(ParquetFilterPushdownSupport.canConvert(filter));
    }

    public void testEndsWithNullSuffixNotPushed() {
        Attribute col = attr("name", DataType.KEYWORD);
        Expression filter = new EndsWith(Source.EMPTY, col, new Literal(Source.EMPTY, null, DataType.KEYWORD));

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertFalse(result.hasPushedFilter());
    }

    public void testEndsWithOnVirtualAttributeIsNotPushed() {
        Attribute virtual = virtualAttr("_file.name", DataType.KEYWORD);
        Expression filter = new EndsWith(Source.EMPTY, virtual, keywordLit(".log"));
        assertEquals(FilterPushdownSupport.Pushability.NO, support.canPush(filter));
    }

    public void testNotOverAndOfContainsAndEndsWithIsRecheck() {
        // See testNotOverAndOfWildcardLikesIsRecheck — same TVL reason.
        Attribute url = attr("url", DataType.KEYWORD);
        Attribute path = attr("path", DataType.KEYWORD);
        Expression c = new Contains(Source.EMPTY, url, keywordLit("google"));
        Expression ew = new EndsWith(Source.EMPTY, path, keywordLit(".log"));
        Expression notAnd = new Not(Source.EMPTY, new And(Source.EMPTY, c, ew));

        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(notAnd));

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(notAnd));
        assertTrue(result.hasPushedFilter());
        assertEquals("RECHECK keeps the conjunct in remainder so FilterExec re-applies", 1, result.remainder().size());
    }

    public void testEndsWithAndEqualsAsSeparateConjuncts() {
        Attribute path = attr("path", DataType.KEYWORD);
        Attribute status = attr("status", DataType.UNSIGNED_LONG);
        Expression ew = new EndsWith(Source.EMPTY, path, keywordLit(".log"));
        Expression statusEq = new Equals(Source.EMPTY, status, new Literal(Source.EMPTY, 200L, DataType.UNSIGNED_LONG), null);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(ew, statusEq));

        assertTrue(result.hasPushedFilter());
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(ew));
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(statusEq));
        assertEquals("EndsWith must be dropped from remainder; only RECHECK remains", 1, result.remainder().size());
        assertTrue("remainder must be the RECHECK conjunct", result.remainder().contains(statusEq));
        assertFalse("remainder must not contain the EndsWith conjunct", result.remainder().contains(ew));
    }

    // --- Virtual column tests ---
    // Virtual columns (engine-synthesized _file.* via ExternalMetadataAttribute / VirtualAttribute,
    // ES document metadata via MetadataAttribute) have no parquet column to read, so every
    // predicate over them must stay non-pushable regardless of the structural shape.

    public void testEqualsOnVirtualAttributeIsNotPushed() {
        Attribute virtual = virtualAttr("_file.size", DataType.LONG);
        Expression filter = new Equals(Source.EMPTY, virtual, longLit(123L), null);
        assertEquals(FilterPushdownSupport.Pushability.NO, support.canPush(filter));
    }

    public void testRangeOnVirtualAttributeIsNotPushed() {
        Attribute virtual = virtualAttr("_file.modified", DataType.DATETIME);
        Expression filter = new Range(Source.EMPTY, virtual, datetimeLit(1L), true, datetimeLit(100L), false, ZoneOffset.UTC);
        assertEquals(FilterPushdownSupport.Pushability.NO, support.canPush(filter));
    }

    public void testInOnVirtualAttributeIsNotPushed() {
        Attribute virtual = virtualAttr("_file.name", DataType.KEYWORD);
        Expression filter = new In(Source.EMPTY, virtual, List.of(keywordLit("a.parquet"), keywordLit("b.parquet")));
        assertEquals(FilterPushdownSupport.Pushability.NO, support.canPush(filter));
    }

    public void testIsNullOnVirtualAttributeIsNotPushed() {
        Attribute virtual = virtualAttr("_file.path", DataType.KEYWORD);
        Expression filter = new IsNull(Source.EMPTY, virtual);
        assertEquals(FilterPushdownSupport.Pushability.NO, support.canPush(filter));
    }

    public void testStartsWithOnVirtualAttributeIsNotPushed() {
        Attribute virtual = virtualAttr("_file.path", DataType.KEYWORD);
        Expression filter = new StartsWith(Source.EMPTY, virtual, keywordLit("/data/"));
        assertEquals(FilterPushdownSupport.Pushability.NO, support.canPush(filter));
    }

    public void testWildcardLikeOnVirtualAttributeIsNotPushed() {
        // The original symptom of #149393: virtual-column LIKE accepted as YES → FilterExec
        // dropped → predicate silently never fires. Stay NO so FilterExec keeps evaluating it.
        Attribute virtual = virtualAttr("_file.name", DataType.KEYWORD);
        Expression filter = new WildcardLike(Source.EMPTY, virtual, new WildcardPattern("*.parquet"));
        assertEquals(FilterPushdownSupport.Pushability.NO, support.canPush(filter));
    }

    /**
     * And(realCol LIKE "x*", _file.name LIKE "y*"): canConvert is disjunctive so the And converts
     * (left arm), but isFullyEvaluable must be RECHECK because the virtual-column conjunct has no
     * predicate block at runtime and must not be dropped from FilterExec.
    *
     */
    public void testAndWithRealAndVirtualLikeIsRecheck() {
        Attribute realCol = attr("url", DataType.KEYWORD);
        Attribute virtualCol = virtualAttr("_file.name", DataType.KEYWORD);
        Expression realLike = new WildcardLike(Source.EMPTY, realCol, new WildcardPattern("*google*"));
        Expression virtualLike = new WildcardLike(Source.EMPTY, virtualCol, new WildcardPattern("*.parquet"));
        Expression and = new And(Source.EMPTY, realLike, virtualLike);
        // The And converts (realLike arm) but must not be YES because virtualLike is not evaluable.
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(and));
    }

    public void testMixedDateComparisonConvertsToYes() {
        Attribute nanos = attr("ts", DataType.DATE_NANOS);
        assertEquals(
            FilterPushdownSupport.Pushability.YES,
            support.canPush(new Equals(Source.EMPTY, nanos, datetimeLit(1_700_000_000_000L), null))
        );
        assertEquals(
            FilterPushdownSupport.Pushability.YES,
            support.canPush(new Equals(Source.EMPTY, attr("ts", DataType.DATETIME), dateNanosLit(1_700_000_000_000_000_000L), null))
        );
    }

    public void testMixedDateInConvertsToYes() {
        Attribute nanos = attr("ts", DataType.DATE_NANOS);
        Expression filter = new In(Source.EMPTY, nanos, List.of(datetimeLit(1_000L), datetimeLit(2_000L)));
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
        Expression reverse = new In(
            Source.EMPTY,
            attr("ts", DataType.DATETIME),
            List.of(dateNanosLit(1_000_000_000L), dateNanosLit(2_000_000_000L))
        );
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(reverse));
    }

    public void testMixedDateRangeConvertsToYes() {
        Attribute nanos = attr("ts", DataType.DATE_NANOS);
        Expression filter = new Range(Source.EMPTY, nanos, datetimeLit(1_000L), true, datetimeLit(2_000L), true, ZoneOffset.UTC);
        // Mixed-bound Range rewrites to And(>=, <=) of column-typed scalar comparisons -> YES.
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(filter));
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(new Not(Source.EMPTY, filter)));
        Attribute date = attr("ts", DataType.DATETIME);
        Expression reverse = new Range(
            Source.EMPTY,
            date,
            dateNanosLit(1_000_000_000L),
            true,
            dateNanosLit(2_000_000_000L),
            true,
            ZoneOffset.UTC
        );
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(reverse));
    }

    public void testMixedNumericComparisonInAndRangeConvertToYes() {
        Attribute id = attr("id", DataType.INTEGER);
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(new LessThan(Source.EMPTY, id, doubleLit(5.5), null)));
        // IN (5.5) alone is a domain contradiction (i < MIN) — TVL-exact as YES.
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(new In(Source.EMPTY, id, List.of(doubleLit(5.5)))));
        Expression mixedRange = new Range(Source.EMPTY, id, intLit(0), true, doubleLit(5.5), true, ZoneOffset.UTC);
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(mixedRange));
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(new Not(Source.EMPTY, mixedRange)));
    }

    public void testMatchingTemporalAndNumericPushability() {
        assertEquals(
            FilterPushdownSupport.Pushability.YES,
            support.canPush(new Equals(Source.EMPTY, attr("ts", DataType.DATETIME), datetimeLit(1_700_000_000_000L), null))
        );
        assertEquals(
            FilterPushdownSupport.Pushability.YES,
            support.canPush(new Equals(Source.EMPTY, attr("ts", DataType.DATE_NANOS), dateNanosLit(1_700_000_000_000_000_000L), null))
        );
        assertEquals(
            FilterPushdownSupport.Pushability.YES,
            support.canPush(new Equals(Source.EMPTY, attr("id", DataType.INTEGER), intLit(42), null))
        );
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(new IsNull(Source.EMPTY, attr("ts", DataType.DATE_NANOS))));
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(new IsNotNull(Source.EMPTY, attr("id", DataType.INTEGER))));
    }

    public void testNestedMixedDateOrAndPushesAfterConvert() {
        Attribute ts = attr("ts", DataType.DATE_NANOS);
        Attribute id = attr("id", DataType.INTEGER);
        Attribute other = attr("other", DataType.INTEGER);
        Expression mixed = new Equals(Source.EMPTY, ts, datetimeLit(1_700_000_000_000L), null);
        Expression intEq = new Equals(Source.EMPTY, id, intLit(1), null);
        Expression otherEq = new Equals(Source.EMPTY, other, intLit(2), null);
        Expression filter = new Or(Source.EMPTY, new And(Source.EMPTY, mixed, intEq), otherEq);
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(filter));
        assertTrue(support.pushFilters(List.of(filter)).hasPushedFilter());
    }

    public void testNestedMixedDateNotAndPushesAfterConvert() {
        Attribute ts = attr("ts", DataType.DATE_NANOS);
        Attribute id = attr("id", DataType.INTEGER);
        Expression mixed = new Equals(Source.EMPTY, ts, datetimeLit(1_700_000_000_000L), null);
        Expression intEq = new Equals(Source.EMPTY, id, intLit(1), null);
        Expression filter = new Not(Source.EMPTY, new And(Source.EMPTY, mixed, intEq));
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(filter));
        assertTrue(support.pushFilters(List.of(filter)).hasPushedFilter());
    }

    public void testNestedMixedDateInOrAndPushesAfterConvert() {
        Attribute ts = attr("ts", DataType.DATE_NANOS);
        Attribute id = attr("id", DataType.INTEGER);
        Attribute other = attr("other", DataType.INTEGER);
        Expression mixedIn = new In(Source.EMPTY, ts, List.of(datetimeLit(1_700_000_000_000L)));
        Expression intEq = new Equals(Source.EMPTY, id, intLit(1), null);
        Expression otherEq = new Equals(Source.EMPTY, other, intLit(2), null);
        Expression filter = new Or(Source.EMPTY, new And(Source.EMPTY, mixedIn, intEq), otherEq);
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(filter));
        assertTrue(support.pushFilters(List.of(filter)).hasPushedFilter());
    }

    public void testNestedMixedNumericOrAndPushesAfterConvert() {
        Attribute id = attr("id", DataType.INTEGER);
        Attribute other = attr("other", DataType.INTEGER);
        Expression mixed = new LessThan(Source.EMPTY, id, doubleLit(5.5), null);
        Expression otherEq = new Equals(Source.EMPTY, other, intLit(2), null);
        Expression filter = new Or(Source.EMPTY, new And(Source.EMPTY, mixed, otherEq), otherEq);
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(filter));
        assertTrue(support.pushFilters(List.of(filter)).hasPushedFilter());
    }

    public void testMixedRecheckRemainderKeepsOriginalExpression() {
        Attribute id = attr("id", DataType.INTEGER);
        Expression mixed = new LessThan(Source.EMPTY, id, doubleLit(5.5), null);
        FilterPushdownSupport.PushdownResult yesResult = support.pushFilters(List.of(mixed));
        assertTrue(yesResult.hasPushedFilter());
        assertTrue("YES mixed comparison drops FilterExec remainder", yesResult.remainder().isEmpty());
        assertThat(yesResult.pushedExpressions().getFirst(), instanceOf(LessThanOrEqual.class));

        // Not(mixedRange) rewrites to Not(And(>=, <=)), which stays RECHECK and keeps the original expression.
        Expression notMixedRange = new Not(
            Source.EMPTY,
            new Range(Source.EMPTY, id, intLit(0), true, doubleLit(5.5), true, ZoneOffset.UTC)
        );
        FilterPushdownSupport.PushdownResult recheckResult = support.pushFilters(List.of(notMixedRange));
        assertTrue(recheckResult.hasPushedFilter());
        assertTrue("RECHECK remainder must keep the original mixed predicate", recheckResult.remainder().contains(notMixedRange));
        assertThat(recheckResult.pushedExpressions().getFirst(), instanceOf(Not.class));
    }

    /**
     * Pins the pushability contract {@code PushStatsToExternalSource.resolveExtraYesPushedPredicates}
     * relies on: after {@link FilterPushdownSupport#pushFilters}, scalar comparison / null-free
     * {@code IN} (including mixed rewritten bounds) and {@link WildcardLike} are
     * {@link FilterPushdownSupport.Pushability#YES} with an empty remainder and rewritten pushed
     * expressions, while {@code Range} and {@code Not(mixedRange)} are
     * {@link FilterPushdownSupport.Pushability#RECHECK} with the original in remainder and covered
     * by {@code rewrite(remainder)}.
     */
    public void testPushFiltersOutputMatchesStatsFoldGateAssumptions() {
        Attribute id = attr("id", DataType.INTEGER);
        Attribute name = attr("name", DataType.KEYWORD);

        Expression comparison = new GreaterThan(Source.EMPTY, id, intLit(20), null);
        Expression in = new In(Source.EMPTY, id, List.of(intLit(1), intLit(2)));
        Expression mixed = new LessThan(Source.EMPTY, id, doubleLit(5.5), null);
        Expression like = new WildcardLike(Source.EMPTY, name, new WildcardPattern("A*"));
        Expression range = new Range(Source.EMPTY, id, intLit(0), true, intLit(10), true, ZoneOffset.UTC);
        Expression notMixedRange = new Not(
            Source.EMPTY,
            new Range(Source.EMPTY, id, intLit(0), true, doubleLit(5.5), true, ZoneOffset.UTC)
        );

        for (Expression filter : List.of(comparison, in, mixed, like)) {
            FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));
            assertTrue(filter + " should push", result.hasPushedFilter());
            assertTrue(filter + " YES must drop FilterExec remainder", result.remainder().isEmpty());
            for (Expression pushed : result.pushedExpressions()) {
                assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(pushed));
            }
        }
        assertEquals(
            List.of(new LessThanOrEqual(Source.EMPTY, id, intLit(5), null)),
            support.pushFilters(List.of(mixed)).pushedExpressions()
        );

        for (Expression filter : List.of(range, notMixedRange)) {
            FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));
            assertTrue(filter + " should push", result.hasPushedFilter());
            assertEquals(filter + " RECHECK must keep the original predicate in FilterExec", List.of(filter), result.remainder());
            List<Expression> coveredByRemainder = Predicates.splitAnd(
                PushdownLiteralConversion.rewrite(Predicates.combineAnd(result.remainder()))
            );
            for (Expression pushed : result.pushedExpressions()) {
                assertEquals(
                    filter + " pushed expression must be RECHECK for stats fold",
                    FilterPushdownSupport.Pushability.RECHECK,
                    support.canPush(pushed)
                );
                assertTrue(
                    filter
                        + " pushed expression must be covered by rewrite(remainder) for stats fold: pushed="
                        + pushed
                        + " covered="
                        + coveredByRemainder,
                    coveredByRemainder.contains(pushed)
                );
            }
        }
    }

    public void testColumnColumnDateAndIntegerStillPushesInteger() {
        Attribute dateCol = attr("ts", DataType.DATETIME);
        Attribute nanosCol = attr("ts2", DataType.DATE_NANOS);
        Attribute id = attr("id", DataType.INTEGER);
        Expression colCol = new Equals(Source.EMPTY, dateCol, nanosCol, null);
        Expression intEq = new Equals(Source.EMPTY, id, intLit(1), null);
        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(colCol, intEq));
        assertTrue(result.hasPushedFilter());
        assertTrue(result.pushedExpressions().contains(intEq));
        assertFalse(result.pushedExpressions().contains(colCol));
        assertTrue(result.remainder().contains(colCol));
        assertFalse(result.remainder().contains(intEq));
    }

    // --- multivalue comparison functions ---
    // The shapes the out-of-band request filter translates into. Each pushes as RECHECK: the pruning bound is its
    // scalar sibling's, and the exact predicate stays in the remainder for the retained FilterExec. hasPushedFilter()
    // is what makes these gates rather than decoration — it is false if canConvert declines, and a filter that never
    // pushes is trivially correct.

    public void testMvContainsPushedAsRecheck() {
        Expression filter = new MvContains(Source.EMPTY, attr("status", DataType.LONG), longLit(200L));

        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(filter));

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertTrue(result.pushedExpressions().contains(filter));
        assertEquals(1, result.remainder().size());
        assertTrue(result.remainder().contains(filter));
    }

    public void testMvIntersectsPushedAsRecheck() {
        Literal values = new Literal(Source.EMPTY, List.of(new BytesRef("alpha"), new BytesRef("beta")), DataType.KEYWORD);
        Expression filter = new MvIntersects(Source.EMPTY, attr("category", DataType.KEYWORD), values);

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(1, result.remainder().size());
    }

    public void testMvInRangePushedAsRecheck() {
        Expression filter = new MvInRange(Source.EMPTY, attr("@timestamp", DataType.DATETIME), datetimeLit(1000L), datetimeLit(2000L));

        FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(filter));

        assertTrue(result.hasPushedFilter());
        assertEquals(1, result.remainder().size());
    }

    public void testMvGreaterAndMvLessPushedAsRecheck() {
        Expression greater = new MvGreater(Source.EMPTY, attr("id", DataType.LONG), longLit(100L));
        Expression less = new MvLess(Source.EMPTY, attr("id", DataType.LONG), longLit(400L));

        assertTrue(support.pushFilters(List.of(greater)).hasPushedFilter());
        assertTrue(support.pushFilters(List.of(less)).hasPushedFilter());
    }

    public void testMvInRangeOnBooleanNotPushed() {
        // BooleanColumn implements SupportsEqNotEq but not SupportsLtGt, so an ordered bound cannot be built —
        // the same decline Range already makes.
        Expression filter = new MvInRange(Source.EMPTY, attr("flag", DataType.BOOLEAN), boolLit(false), boolLit(true));

        assertFalse(support.pushFilters(List.of(filter)).hasPushedFilter());
    }

    public void testMvContainsOnBooleanPushed() {
        // Equality on a boolean is fine — only the ordered forms decline.
        Expression filter = new MvContains(Source.EMPTY, attr("flag", DataType.BOOLEAN), boolLit(true));

        assertTrue(support.pushFilters(List.of(filter)).hasPushedFilter());
    }

    public void testMvContainsOnVirtualColumnNotPushed() {
        Expression filter = new MvContains(Source.EMPTY, virtualAttr("_file.name", DataType.KEYWORD), keywordLit("a.parquet"));

        assertFalse(support.pushFilters(List.of(filter)).hasPushedFilter());
    }

    public void testMvContainsWithMismatchedDateLiteralNotPushed() {
        Expression filter = new MvContains(Source.EMPTY, attr("@timestamp", DataType.DATETIME), dateNanosLit(1000L));

        assertFalse(support.pushFilters(List.of(filter)).hasPushedFilter());
    }

    public void testMvFormsOnDateNanosColumnPushedAsRecheck() {
        // A time filter over a nanosecond-resolution column is the other half of the time-picker shape; the
        // datetime half is covered by testMvInRangePushedAsRecheck. Both types are in the supported set, so a
        // decline here would mean a time filter silently stops pruning on one of them.
        Attribute ts = attr("@timestamp", DataType.DATE_NANOS);
        assertTrue(
            support.pushFilters(List.of(new MvInRange(Source.EMPTY, ts, dateNanosLit(1_000L), dateNanosLit(2_000L)))).hasPushedFilter()
        );
        assertTrue(support.pushFilters(List.of(new MvContains(Source.EMPTY, ts, dateNanosLit(1_000L)))).hasPushedFilter());
        assertTrue(support.pushFilters(List.of(new MvGreater(Source.EMPTY, ts, dateNanosLit(1_000L)))).hasPushedFilter());
        assertTrue(support.pushFilters(List.of(new MvLess(Source.EMPTY, ts, dateNanosLit(2_000L)))).hasPushedFilter());
    }

    public void testMvInRangeWithMismatchedDateBoundNotPushed() {
        // The bound types have to agree with the column, the same way the scalar Range does — a datetime bound
        // on a date_nanos column is a thousand-fold error, not a rescale.
        Attribute ts = attr("@timestamp", DataType.DATE_NANOS);
        assertFalse(
            support.pushFilters(List.of(new MvInRange(Source.EMPTY, ts, datetimeLit(1_000L), datetimeLit(2_000L)))).hasPushedFilter()
        );
    }

    public void testMvGreaterAndMvLessOnBooleanNotPushed() {
        // Same reason as the mv_in_range case: BooleanColumn has no ordered comparison to build.
        assertFalse(
            support.pushFilters(List.of(new MvGreater(Source.EMPTY, attr("flag", DataType.BOOLEAN), boolLit(false)))).hasPushedFilter()
        );
        assertFalse(
            support.pushFilters(List.of(new MvLess(Source.EMPTY, attr("flag", DataType.BOOLEAN), boolLit(true)))).hasPushedFilter()
        );
    }

    // --- IP pushdown (late materialization RECHECK; Range / mv_in_range declined) ---

    public void testIpPredicatesPushedAsRecheckAndRangesDeclined() {
        Attribute ipCol = attr("src_ip", DataType.IP);
        Attribute kwCol = attr("tag", DataType.KEYWORD);
        Literal ip1 = ipLit("10.0.0.1");
        Literal ip2 = ipLit("10.0.0.2");

        List<Expression> recheckExprs = List.of(
            new Equals(Source.EMPTY, ipCol, ip1, null),
            new NotEquals(Source.EMPTY, ipCol, ip1, null),
            new In(Source.EMPTY, ipCol, List.of(ip1, ip2)),
            new GreaterThan(Source.EMPTY, ipCol, ip1, null),
            new LessThanOrEqual(Source.EMPTY, ipCol, ip2, null),
            new IsNull(Source.EMPTY, ipCol),
            new IsNotNull(Source.EMPTY, ipCol),
            new Or(Source.EMPTY, new Equals(Source.EMPTY, ipCol, ip1, null), new Equals(Source.EMPTY, kwCol, keywordLit("a"), null)),
            new Not(Source.EMPTY, new Equals(Source.EMPTY, ipCol, ip1, null)),
            new Not(Source.EMPTY, new In(Source.EMPTY, ipCol, List.of(ip1, ip2))),
            new MvContains(Source.EMPTY, ipCol, ip1),
            new MvIntersects(
                Source.EMPTY,
                ipCol,
                new Literal(Source.EMPTY, List.of(StringUtils.parseIP("10.0.0.1"), StringUtils.parseIP("10.0.0.2")), DataType.IP)
            ),
            new MvGreater(Source.EMPTY, ipCol, ip1),
            new MvLess(Source.EMPTY, ipCol, ip2)
        );
        for (Expression expr : recheckExprs) {
            assertEquals("Expected RECHECK for " + expr, FilterPushdownSupport.Pushability.RECHECK, support.canPush(expr));
            assertFalse(
                "IP predicates must not be YES (FilterExec must stay): " + expr,
                ParquetFilterPushdownSupport.isFullyEvaluable(expr)
            );
            FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(expr));
            assertTrue("Expected pushed filter for " + expr, result.hasPushedFilter());
            assertEquals("Expected remainder for RECHECK: " + expr, List.of(expr), result.remainder());
        }

        // Range / mv_in_range on IP are declined until evaluateRange supports BytesRefBlock.
        Expression ipRange = new Range(Source.EMPTY, ipCol, ip1, true, ip2, true, ZoneOffset.UTC);
        Expression ipMvInRange = new MvInRange(Source.EMPTY, ipCol, ip1, ip2);
        assertEquals(FilterPushdownSupport.Pushability.NO, support.canPush(ipRange));
        assertEquals(FilterPushdownSupport.Pushability.NO, support.canPush(ipMvInRange));
        assertFalse(support.pushFilters(List.of(ipRange)).hasPushedFilter());
        assertFalse(support.pushFilters(List.of(ipMvInRange)).hasPushedFilter());
    }

    /**
     * Dictionary-pruning and permanent {@code IS NULL} guard: {@code DataType.IP} value
     * predicates translate to {@link IpIntervalSetPredicate}-backed {@link Operators.UserDefined}
     * filters, whereas {@code ip IS NULL} must permanently remain {@code null} because unparseable
     * strings become nulls after decoding while physical {@code null_count} is 0.
     */
    public void testIpToFilterPredicateIsNullBaseline() {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("src_ip")
            .named("test_schema");
        Attribute ipCol = attr("src_ip", DataType.IP);

        assertTrue(
            "translates ip == to UserDefined IpIntervalSetPredicate",
            new ParquetPushedExpressions(List.of(new Equals(Source.EMPTY, ipCol, ipLit("10.0.0.1"), null))).toFilterPredicate(
                schema
            ) instanceof Operators.UserDefined<?, ?>
        );
        // Permanent guard: IS NULL must never translate to a Parquet FilterPredicate on string-backed ip.
        assertNull(
            "ip IS NULL must never translate to FilterPredicate (coercion failure produces logical nulls)",
            new ParquetPushedExpressions(List.of(new IsNull(Source.EMPTY, ipCol))).toFilterPredicate(schema)
        );
    }

    public void testCompoundOrWithNestedAndColumnValuedInTranslatesSafely() {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("a")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("b")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("c")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("d")
            .named("compound_in_schema");

        // KEYWORD: IN declines without throwing, nested AND keeps gt(a), OR translates to or(gt(a), lt(d)).
        Attribute kwA = attr("a", DataType.KEYWORD);
        Attribute kwB = attr("b", DataType.KEYWORD);
        Attribute kwC = attr("c", DataType.KEYWORD);
        Attribute kwD = attr("d", DataType.KEYWORD);
        Expression kwOr = new Or(
            Source.EMPTY,
            new And(
                Source.EMPTY,
                new GreaterThan(Source.EMPTY, kwA, keywordLit("10.0.0.1"), null),
                new In(Source.EMPTY, kwB, List.of(keywordLit("10.0.0.2"), kwC))
            ),
            new LessThan(Source.EMPTY, kwD, keywordLit("10.0.0.3"), null)
        );
        FilterPushdownSupport.PushdownResult kwResult = support.pushFilters(List.of(kwOr));
        assertTrue(kwResult.hasPushedFilter());
        FilterPredicate expected = FilterApi.or(
            FilterApi.gt(FilterApi.binaryColumn("a"), Binary.fromString("10.0.0.1")),
            FilterApi.lt(FilterApi.binaryColumn("d"), Binary.fromString("10.0.0.3"))
        );
        assertEquals(expected, ((ParquetPushedExpressions) kwResult.pushedFilter()).toFilterPredicate(schema));

        // IP: IN declines without throwing, nested AND keeps gt(a), OR translates to or(UserDefined(a), UserDefined(d)).
        Attribute ipA = attr("a", DataType.IP);
        Attribute ipB = attr("b", DataType.IP);
        Attribute ipC = attr("c", DataType.IP);
        Attribute ipD = attr("d", DataType.IP);
        Expression ipOr = new Or(
            Source.EMPTY,
            new And(
                Source.EMPTY,
                new GreaterThan(Source.EMPTY, ipA, ipLit("10.0.0.1"), null),
                new In(Source.EMPTY, ipB, List.of(ipLit("10.0.0.2"), ipC))
            ),
            new LessThan(Source.EMPTY, ipD, ipLit("10.0.0.3"), null)
        );
        FilterPushdownSupport.PushdownResult ipResult = support.pushFilters(List.of(ipOr));
        assertTrue(ipResult.hasPushedFilter());
        FilterPredicate ipFp = ((ParquetPushedExpressions) ipResult.pushedFilter()).toFilterPredicate(schema);
        assertTrue("Expected Operators.Or, got " + ipFp, ipFp instanceof Operators.Or);
        Operators.Or orNode = (Operators.Or) ipFp;
        assertTrue(orNode.getLeft() instanceof Operators.UserDefined<?, ?>);
        assertTrue(orNode.getRight() instanceof Operators.UserDefined<?, ?>);
    }

    // --- CIDR_MATCH pushdown (PR4a: late materialization RECHECK) ---

    public void testCidrMatchPushedAsRecheck() {
        Attribute ipCol = attr("src_ip", DataType.IP);
        Attribute ipCol2 = attr("dst_ip", DataType.IP);
        Attribute kwCol = attr("tag", DataType.KEYWORD);
        Literal v4Cidr = keywordLit("10.0.0.0/8");
        Literal v4Subnet = keywordLit("10.0.0.0/24");
        Literal v6Cidr = keywordLit("2001:db8::/32");
        Literal singleIp = keywordLit("10.0.0.7");
        Literal textCidr = new Literal(Source.EMPTY, new BytesRef("10.0.0.0/8"), DataType.TEXT);

        List<Expression> rootCidrExprs = List.of(
            new CIDRMatch(Source.EMPTY, ipCol, List.of(v4Cidr)),
            new CIDRMatch(Source.EMPTY, ipCol, List.of(v4Subnet, v6Cidr)),
            new CIDRMatch(Source.EMPTY, ipCol, List.of(singleIp)),
            new CIDRMatch(Source.EMPTY, ipCol, List.of(textCidr)),
            new Not(Source.EMPTY, new CIDRMatch(Source.EMPTY, ipCol, List.of(v4Cidr)))
        );
        for (Expression expr : rootCidrExprs) {
            assertEquals("Expected RECHECK for " + expr, FilterPushdownSupport.Pushability.RECHECK, support.canPush(expr));
            assertFalse("CIDR_MATCH must stay RECHECK (not YES): " + expr, ParquetFilterPushdownSupport.isFullyEvaluable(expr));
            assertFalse("Root CIDR must not qualify as pre-IP: " + expr, ParquetFilterPushdownSupport.canConvertWithoutIp(expr));
            FilterPushdownSupport.PushdownResult result = support.pushFilters(List.of(expr));
            assertTrue("Expected pushed filter for " + expr, result.hasPushedFilter());
            assertEquals("Expected remainder for RECHECK: " + expr, List.of(expr), result.remainder());
            assertEquals(Set.of("src_ip"), ((ParquetPushedExpressions) result.pushedFilter()).predicateColumnNames());
        }

        // Nested CIDR_MATCH inside compounds keeps parent recursive admission without pulling the CIDR
        // column into Phase 1 late materialization, while predicateColumnNames() tracks it for
        // FilterPredicate dictionary preloading.
        Expression compoundOr = new Or(
            Source.EMPTY,
            new And(
                Source.EMPTY,
                new Equals(Source.EMPTY, ipCol, keywordLit("10.0.0.1"), null),
                new CIDRMatch(Source.EMPTY, ipCol2, List.of(v4Cidr))
            ),
            new Equals(Source.EMPTY, kwCol, keywordLit("a"), null)
        );
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(compoundOr));
        FilterPushdownSupport.PushdownResult compoundResult = support.pushFilters(List.of(compoundOr));
        assertTrue(compoundResult.hasPushedFilter());
        ParquetPushedExpressions compoundPushed = (ParquetPushedExpressions) compoundResult.pushedFilter();
        assertEquals(Set.of("src_ip", "tag", "dst_ip"), compoundPushed.predicateColumnNames());
        assertEquals(Set.of("src_ip", "tag"), compoundPushed.lateMaterializationColumnNames());
    }

    public void testCidrMatchDeclineGuards() {
        Attribute ipCol = attr("src_ip", DataType.IP);
        Attribute kwCol = attr("tag", DataType.KEYWORD);
        List<Expression> declined = List.of(
            new CIDRMatch(Source.EMPTY, ipCol, List.of(keywordLit("::ffff:10.0.0.0/104"))),
            new CIDRMatch(Source.EMPTY, ipCol, List.of(keywordLit("10.0.0.1/33"))),
            new CIDRMatch(Source.EMPTY, ipCol, List.of(keywordLit("not-a-cidr"))),
            new CIDRMatch(Source.EMPTY, ipCol, List.of(keywordLit(""))),
            new CIDRMatch(Source.EMPTY, ipCol, List.of(new Literal(Source.EMPTY, null, DataType.KEYWORD))),
            new CIDRMatch(Source.EMPTY, ipCol, List.of(keywordLit("10.0.0.0/8"), keywordLit("not-a-cidr"))),
            new CIDRMatch(Source.EMPTY, ipCol, List.of(new Literal(Source.EMPTY, List.of(new BytesRef("10.0.0.0/8")), DataType.KEYWORD))),
            new CIDRMatch(Source.EMPTY, ipCol, List.of(new Concat(Source.EMPTY, keywordLit("10.0.0.0"), List.of(keywordLit("/8"))))),
            new CIDRMatch(Source.EMPTY, ipCol, List.of(attr("cidr_col", DataType.KEYWORD))),
            new CIDRMatch(Source.EMPTY, virtualAttr("_file.name", DataType.IP), List.of(keywordLit("10.0.0.0/8"))),
            new CIDRMatch(Source.EMPTY, attr("kw", DataType.KEYWORD), List.of(keywordLit("10.0.0.0/8"))),
            new Or(
                Source.EMPTY,
                new CIDRMatch(Source.EMPTY, ipCol, List.of(keywordLit("10.0.0.0/8"))),
                new Equals(Source.EMPTY, kwCol, keywordLit("a"), null)
            ),
            new Not(Source.EMPTY, new Not(Source.EMPTY, new CIDRMatch(Source.EMPTY, ipCol, List.of(keywordLit("10.0.0.0/8")))))
        );
        for (Expression expr : declined) {
            assertEquals("Expected NO for " + expr, FilterPushdownSupport.Pushability.NO, support.canPush(expr));
            assertFalse("Expected no push for " + expr, support.pushFilters(List.of(expr)).hasPushedFilter());
        }
    }

    public void testScalarYesAndRecheckBoundaryMatrix() {
        List<Expression> yesExprs = List.of(
            new Equals(Source.EMPTY, attr("i", DataType.INTEGER), intLit(7), null),
            new NotEquals(Source.EMPTY, attr("i", DataType.INTEGER), intLit(7), null),
            new LessThan(Source.EMPTY, attr("i", DataType.INTEGER), intLit(7), null),
            new LessThanOrEqual(Source.EMPTY, attr("i", DataType.INTEGER), intLit(7), null),
            new GreaterThan(Source.EMPTY, attr("i", DataType.INTEGER), intLit(7), null),
            new GreaterThanOrEqual(Source.EMPTY, attr("i", DataType.INTEGER), intLit(7), null),
            new In(Source.EMPTY, attr("i", DataType.INTEGER), List.of(intLit(1), intLit(2))),
            new Equals(Source.EMPTY, attr("l", DataType.LONG), longLit(7L), null),
            new LessThan(Source.EMPTY, attr("l", DataType.LONG), longLit(7L), null),
            new In(Source.EMPTY, attr("l", DataType.LONG), List.of(longLit(1L), longLit(2L))),
            new Equals(Source.EMPTY, attr("d", DataType.DOUBLE), doubleLit(1.5), null),
            new GreaterThanOrEqual(Source.EMPTY, attr("d", DataType.DOUBLE), doubleLit(-0.0), null),
            new In(Source.EMPTY, attr("d", DataType.DOUBLE), List.of(doubleLit(1.5), doubleLit(2.5))),
            new Equals(Source.EMPTY, attr("k", DataType.KEYWORD), keywordLit("a"), null),
            new LessThan(Source.EMPTY, attr("k", DataType.KEYWORD), keywordLit("z"), null),
            new In(Source.EMPTY, attr("k", DataType.KEYWORD), List.of(keywordLit("a"), keywordLit("b"))),
            new Equals(Source.EMPTY, attr("b", DataType.BOOLEAN), boolLit(true), null),
            new NotEquals(Source.EMPTY, attr("b", DataType.BOOLEAN), boolLit(false), null),
            new In(Source.EMPTY, attr("b", DataType.BOOLEAN), List.of(boolLit(true))),
            new Equals(Source.EMPTY, attr("dt", DataType.DATETIME), datetimeLit(1_000L), null),
            new GreaterThan(Source.EMPTY, attr("dt", DataType.DATETIME), datetimeLit(1_000L), null),
            new In(Source.EMPTY, attr("dt", DataType.DATETIME), List.of(datetimeLit(1_000L), datetimeLit(2_000L))),
            new Equals(Source.EMPTY, attr("dn", DataType.DATE_NANOS), dateNanosLit(1_000_000L), null),
            new LessThanOrEqual(Source.EMPTY, attr("dn", DataType.DATE_NANOS), dateNanosLit(1_000_000L), null),
            new In(Source.EMPTY, attr("dn", DataType.DATE_NANOS), List.of(dateNanosLit(1_000_000L)))
        );
        for (Expression expr : yesExprs) {
            assertEquals("Expected YES for " + expr, FilterPushdownSupport.Pushability.YES, support.canPush(expr));
            Expression negated = new Not(Source.EMPTY, expr);
            assertEquals("Expected YES for " + negated, FilterPushdownSupport.Pushability.YES, support.canPush(negated));
            FilterPushdownSupport.PushdownResult res = support.pushFilters(List.of(expr, negated));
            assertTrue(res.hasPushedFilter());
            assertTrue("Expected empty remainder for YES pair " + expr, res.remainder().isEmpty());
        }

        // Mixed LIKE + scalar + Not(scalar) under AND is YES.
        Expression andYes = new And(
            Source.EMPTY,
            new WildcardLike(Source.EMPTY, attr("k", DataType.KEYWORD), new WildcardPattern("*x*")),
            new Not(Source.EMPTY, new In(Source.EMPTY, attr("i", DataType.INTEGER), List.of(intLit(1), intLit(2))))
        );
        assertEquals(FilterPushdownSupport.Pushability.YES, support.canPush(andYes));
        assertTrue(support.pushFilters(List.of(andYes)).remainder().isEmpty());

        // Non-promoted / boundary shapes must stay RECHECK.
        Expression nullBearingIn = new In(
            Source.EMPTY,
            attr("i", DataType.INTEGER),
            List.of(intLit(1), new Literal(Source.EMPTY, null, DataType.INTEGER))
        );
        // Non-Literal foldable in In: exactness gate rejects non-Literal items before canConvert/isIn.
        Expression nonLiteralFoldableIn = new In(
            Source.EMPTY,
            attr("k", DataType.KEYWORD),
            List.of(new Concat(Source.EMPTY, keywordLit("a"), List.of(keywordLit("b"))))
        );
        assertFalse(ParquetFilterPushdownSupport.isExactScalarPredicate(nonLiteralFoldableIn));
        Expression scalarEq = new Equals(Source.EMPTY, attr("i", DataType.INTEGER), intLit(1), null);
        Expression scalarEq2 = new Equals(Source.EMPTY, attr("l", DataType.LONG), longLit(2L), null);
        Expression geoEq = new Equals(
            Source.EMPTY,
            attr("geo", DataType.GEO_POINT),
            new Literal(Source.EMPTY, new BytesRef("p"), DataType.GEO_POINT),
            null
        );
        List<Expression> recheckExprs = List.of(
            nullBearingIn,
            new Not(Source.EMPTY, nullBearingIn),
            new Equals(Source.EMPTY, attr("ul", DataType.UNSIGNED_LONG), new Literal(Source.EMPTY, 1L, DataType.UNSIGNED_LONG), null),
            new In(Source.EMPTY, attr("ul", DataType.UNSIGNED_LONG), List.of(new Literal(Source.EMPTY, 1L, DataType.UNSIGNED_LONG))),
            new Equals(Source.EMPTY, attr("ip", DataType.IP), ipLit("10.0.0.1"), null),
            new In(Source.EMPTY, attr("ip", DataType.IP), List.of(ipLit("10.0.0.1"))),
            new Range(Source.EMPTY, attr("i", DataType.INTEGER), intLit(1), true, intLit(5), true, ZoneOffset.UTC),
            new Not(Source.EMPTY, new Range(Source.EMPTY, attr("i", DataType.INTEGER), intLit(1), true, intLit(5), true, ZoneOffset.UTC)),
            new IsNull(Source.EMPTY, attr("i", DataType.INTEGER)),
            new IsNotNull(Source.EMPTY, attr("i", DataType.INTEGER)),
            new Or(Source.EMPTY, scalarEq, scalarEq2),
            new Not(Source.EMPTY, new And(Source.EMPTY, scalarEq, scalarEq2)),
            new Not(Source.EMPTY, new Or(Source.EMPTY, scalarEq, scalarEq2)),
            new Not(Source.EMPTY, new Not(Source.EMPTY, scalarEq)),
            new And(Source.EMPTY, scalarEq, geoEq),
            new And(Source.EMPTY, scalarEq, nullBearingIn)
        );
        for (Expression expr : recheckExprs) {
            assertEquals("Expected RECHECK for " + expr, FilterPushdownSupport.Pushability.RECHECK, support.canPush(expr));
            FilterPushdownSupport.PushdownResult res = support.pushFilters(List.of(expr));
            assertEquals("RECHECK must retain original expression for " + expr, List.of(expr), res.remainder());
        }

        // Unsafe mixed-numeric IN expressions must be declined before pruning so In's common-type
        // DOUBLE domain (-0.0 != +0.0 and |l| >= 2^53 double rounding) runs in FilterExec.
        Expression intNegZeroIn = new In(Source.EMPTY, attr("i", DataType.INTEGER), List.of(doubleLit(-0.0d), doubleLit(2.0d)));
        Expression longPrecisionIn = new In(Source.EMPTY, attr("l", DataType.LONG), List.of(longLit(9007199254740992L), doubleLit(0.5d)));
        for (Expression unsafeIn : List.of(
            intNegZeroIn,
            new Not(Source.EMPTY, intNegZeroIn),
            longPrecisionIn,
            new Not(Source.EMPTY, longPrecisionIn)
        )) {
            assertEquals("Expected NO for unsafe mixed IN " + unsafeIn, FilterPushdownSupport.Pushability.NO, support.canPush(unsafeIn));
            FilterPushdownSupport.PushdownResult res = support.pushFilters(List.of(unsafeIn));
            assertFalse("Unsafe mixed IN must not push: " + unsafeIn, res.hasPushedFilter());
            assertEquals(List.of(unsafeIn), res.remainder());
        }

        // Nested pushability helper preserves LIKE-only YES contract.
        Expression like = new WildcardLike(Source.EMPTY, attr("k", DataType.KEYWORD), new WildcardPattern("a*"));
        assertEquals(FilterPushdownSupport.Pushability.YES, ParquetFilterPushdownSupport.canPushForNested(like));
        assertEquals(FilterPushdownSupport.Pushability.RECHECK, ParquetFilterPushdownSupport.canPushForNested(scalarEq));
    }

    public void testMultivaluedColumnsExcludedFromYesPromotion() {
        Attribute id = attr("id", DataType.LONG);
        Attribute tags = attr("tags", DataType.KEYWORD);
        Expression flatEq = new Equals(Source.EMPTY, id, longLit(1L), null);
        Expression mvEq = new Equals(Source.EMPTY, tags, keywordLit("x"), null);
        Expression mvNotEq = new Not(Source.EMPTY, mvEq);
        Expression mvIn = new In(Source.EMPTY, tags, List.of(keywordLit("x"), keywordLit("y")));
        Expression mvLike = new WildcardLike(Source.EMPTY, tags, new WildcardPattern("x*"));
        Expression mvNotLike = new Not(Source.EMPTY, mvLike);
        Expression mvStartsWith = new StartsWith(Source.EMPTY, tags, keywordLit("x"));
        Expression mixedAnd = new And(Source.EMPTY, flatEq, mvEq);

        FilterPushdownSupport mvSupport = new ParquetFilterPushdownSupport().withMultivaluedColumns(Set.of("tags"));
        assertEquals(FilterPushdownSupport.Pushability.YES, mvSupport.canPush(flatEq));
        for (Expression expr : List.of(mvEq, mvNotEq, mvIn, mvLike, mvNotLike, mvStartsWith, mixedAnd)) {
            assertEquals(
                "Expected RECHECK for MV column predicate " + expr,
                FilterPushdownSupport.Pushability.RECHECK,
                mvSupport.canPush(expr)
            );
        }

        FilterPushdownSupport.PushdownResult res = mvSupport.pushFilters(List.of(flatEq, mvEq, mvLike));
        assertTrue(res.hasPushedFilter());
        assertEquals(List.of(mvEq, mvLike), res.remainder());
    }

    // --- helpers ---

    private static Attribute attr(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, name, type);
    }

    private static Attribute virtualAttr(String name, DataType type) {
        return new org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute(Source.EMPTY, name, type);
    }

    private static Literal intLit(int value) {
        return new Literal(Source.EMPTY, value, DataType.INTEGER);
    }

    private static Literal longLit(long value) {
        return new Literal(Source.EMPTY, value, DataType.LONG);
    }

    private static Literal doubleLit(double value) {
        return new Literal(Source.EMPTY, value, DataType.DOUBLE);
    }

    private static Literal keywordLit(String value) {
        return new Literal(Source.EMPTY, new BytesRef(value), DataType.KEYWORD);
    }

    private static Literal boolLit(boolean value) {
        return new Literal(Source.EMPTY, value, DataType.BOOLEAN);
    }

    private static Literal datetimeLit(long millis) {
        return new Literal(Source.EMPTY, millis, DataType.DATETIME);
    }

    private static Literal dateNanosLit(long nanos) {
        return new Literal(Source.EMPTY, nanos, DataType.DATE_NANOS);
    }

    private static Literal ipLit(String ip) {
        return new Literal(Source.EMPTY, StringUtils.parseIP(ip), DataType.IP);
    }
}
