/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDatetime;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToInteger;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToLong;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToLongBase;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.Bound;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.Constraint;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.InversionOutcome;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.RangeBounds;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.StepResult;

import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

public class CastFilterInverterTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;
    private static final FilterExpressionInverter INVERTER = FilterExpressionInverter.production();

    private static Attribute attr(String name, DataType type) {
        return new ReferenceAttribute(SRC, name, type);
    }

    private static Literal kw(String s) {
        return new Literal(SRC, new BytesRef(s), DataType.KEYWORD);
    }

    private static Constraint values(DataType type, Literal... lits) {
        return FilterExpressionInverter.valueSet(type, Arrays.asList(lits)).orElseThrow();
    }

    private static Expression materialize(InversionOutcome outcome) {
        assertThat(outcome, instanceOf(InversionOutcome.Sound.class));
        InversionOutcome.Sound sound = (InversionOutcome.Sound) outcome;
        return FilterExpressionInverter.materializeTerminal(SRC, sound.attribute(), sound.constraint()).orElseThrow();
    }

    public void testToStringIntAndLongCanonicalAndExtrema() {
        Attribute intCol = attr("proto", DataType.INTEGER);
        ToString toStrInt = new ToString(SRC, intCol, null);
        Constraint mixed = values(
            DataType.KEYWORD,
            kw("06"),
            kw("+6"),
            kw("-0"),
            kw(" 6"),
            kw("6.0"),
            kw("abc"),
            kw("2147483648"),
            kw("-2147483649"),
            kw(Integer.toString(Integer.MIN_VALUE)),
            kw("17"),
            kw(Integer.toString(Integer.MAX_VALUE))
        );
        assertThat(
            materialize(INVERTER.invert(toStrInt, mixed)),
            is(
                new In(
                    SRC,
                    intCol,
                    List.of(
                        new Literal(SRC, Integer.MIN_VALUE, DataType.INTEGER),
                        new Literal(SRC, 17, DataType.INTEGER),
                        new Literal(SRC, Integer.MAX_VALUE, DataType.INTEGER)
                    )
                )
            )
        );
        assertThat(INVERTER.invert(toStrInt, values(DataType.KEYWORD, kw("06"), kw("-0"), kw("2147483648"))), is(InversionOutcome.EMPTY));

        Literal truncatedUtf8 = new Literal(SRC, new BytesRef(new byte[] { (byte) 0xc2 }), DataType.KEYWORD);
        Literal over20Bytes = kw("123456789012345678901");
        assertThat(
            materialize(INVERTER.invert(toStrInt, values(DataType.KEYWORD, truncatedUtf8, over20Bytes, kw("17")))),
            is(new In(SRC, intCol, List.of(new Literal(SRC, 17, DataType.INTEGER))))
        );
        assertThat(INVERTER.invert(toStrInt, values(DataType.KEYWORD, truncatedUtf8, over20Bytes)), is(InversionOutcome.EMPTY));

        BytesRef outOfBoundsSlice = new BytesRef("7");
        outOfBoundsSlice.offset = outOfBoundsSlice.bytes.length;
        assertThat(
            INVERTER.invert(toStrInt, values(DataType.KEYWORD, kw("17"), new Literal(SRC, outOfBoundsSlice, DataType.KEYWORD))),
            instanceOf(InversionOutcome.Unsupported.class)
        );

        RangeBounds kwRange = RangeBounds.between(DataType.KEYWORD, kw("10"), true, kw("20"), true);
        assertThat(INVERTER.invert(toStrInt, kwRange), instanceOf(InversionOutcome.Unsupported.class));

        Attribute longCol = attr("id", DataType.LONG);
        ToString toStrLong = new ToString(SRC, longCol, null);
        InversionOutcome longOut = INVERTER.invert(
            toStrLong,
            values(
                DataType.KEYWORD,
                kw("-0"),
                kw("9223372036854775808"),
                kw(Long.toString(Long.MIN_VALUE)),
                kw(Long.toString(Long.MAX_VALUE))
            )
        );
        assertThat(
            materialize(longOut),
            is(
                new In(
                    SRC,
                    longCol,
                    List.of(new Literal(SRC, Long.MIN_VALUE, DataType.LONG), new Literal(SRC, Long.MAX_VALUE, DataType.LONG))
                )
            )
        );
    }

    public void testToLongIntValueSetAndRangeClamping() {
        Attribute intCol = attr("k", DataType.INTEGER);
        ToLong toLong = new ToLong(SRC, intCol);

        InversionOutcome vsOut = INVERTER.invert(
            toLong,
            values(
                DataType.LONG,
                new Literal(SRC, (long) Integer.MIN_VALUE - 1L, DataType.LONG),
                new Literal(SRC, (long) Integer.MIN_VALUE, DataType.LONG),
                new Literal(SRC, 42L, DataType.LONG),
                new Literal(SRC, (long) Integer.MAX_VALUE + 1L, DataType.LONG)
            )
        );
        assertThat(
            materialize(vsOut),
            is(new In(SRC, intCol, List.of(new Literal(SRC, Integer.MIN_VALUE, DataType.INTEGER), new Literal(SRC, 42, DataType.INTEGER))))
        );
        assertThat(
            INVERTER.invert(toLong, values(DataType.LONG, new Literal(SRC, (long) Integer.MAX_VALUE + 1L, DataType.LONG))),
            is(InversionOutcome.EMPTY)
        );

        record RangeCase(Long lo, boolean loInc, Long hi, boolean hiInc, Expression expected) {}
        Literal minLit = new Literal(SRC, Integer.MIN_VALUE, DataType.INTEGER);
        Literal maxLit = new Literal(SRC, Integer.MAX_VALUE, DataType.INTEGER);
        List<RangeCase> cases = List.of(
            new RangeCase(
                (long) Integer.MIN_VALUE - 5L,
                false,
                (long) Integer.MAX_VALUE + 5L,
                false,
                new And(SRC, new GreaterThanOrEqual(SRC, intCol, minLit), new LessThanOrEqual(SRC, intCol, maxLit))
            ),
            new RangeCase((long) Integer.MAX_VALUE, true, null, false, new GreaterThanOrEqual(SRC, intCol, maxLit)),
            new RangeCase(null, false, (long) Integer.MIN_VALUE, true, new LessThanOrEqual(SRC, intCol, minLit)),
            new RangeCase((long) Integer.MIN_VALUE, false, null, false, new GreaterThan(SRC, intCol, minLit)),
            new RangeCase(null, false, (long) Integer.MAX_VALUE, false, new LessThan(SRC, intCol, maxLit)),
            new RangeCase((long) Integer.MAX_VALUE, false, null, false, null),
            new RangeCase(null, false, (long) Integer.MIN_VALUE, false, null),
            new RangeCase(5L, false, 6L, false, null)
        );
        for (RangeCase rc : cases) {
            Constraint bounds = FilterExpressionInverter.rangeBounds(
                DataType.LONG,
                rc.lo() == null ? null : new Bound(new Literal(SRC, rc.lo(), DataType.LONG), rc.loInc()),
                rc.hi() == null ? null : new Bound(new Literal(SRC, rc.hi(), DataType.LONG), rc.hiInc())
            ).orElseThrow();
            InversionOutcome out = INVERTER.invert(toLong, bounds);
            if (rc.expected() == null) {
                assertThat(out, is(InversionOutcome.EMPTY));
            } else {
                assertThat(materialize(out), is(rc.expected()));
            }
        }
    }

    public void testToDatetimeLongValueSetAndRanges() {
        Attribute tsCol = attr("epoch_ms", DataType.LONG);
        ToDatetime toDt = new ToDatetime(SRC, tsCol, null);

        InversionOutcome vsOut = INVERTER.invert(
            toDt,
            values(
                DataType.DATETIME,
                new Literal(SRC, Long.MIN_VALUE, DataType.DATETIME),
                new Literal(SRC, 1_700_000_000_000L, DataType.DATETIME)
            )
        );
        assertThat(
            materialize(vsOut),
            is(
                new In(
                    SRC,
                    tsCol,
                    List.of(new Literal(SRC, Long.MIN_VALUE, DataType.LONG), new Literal(SRC, 1_700_000_000_000L, DataType.LONG))
                )
            )
        );

        RangeBounds dtRange = RangeBounds.between(
            DataType.DATETIME,
            new Literal(SRC, Long.MIN_VALUE, DataType.DATETIME),
            false,
            new Literal(SRC, Long.MAX_VALUE, DataType.DATETIME),
            true
        );
        assertThat(
            materialize(INVERTER.invert(toDt, dtRange)),
            is(
                new And(
                    SRC,
                    new GreaterThan(SRC, tsCol, new Literal(SRC, Long.MIN_VALUE, DataType.LONG)),
                    new LessThanOrEqual(SRC, tsCol, new Literal(SRC, Long.MAX_VALUE, DataType.LONG))
                )
            )
        );
        assertThat(
            INVERTER.invert(
                toDt,
                RangeBounds.between(
                    DataType.DATETIME,
                    new Literal(SRC, 10L, DataType.DATETIME),
                    false,
                    new Literal(SRC, 11L, DataType.DATETIME),
                    false
                )
            ),
            is(InversionOutcome.EMPTY)
        );
    }

    public void testCastChainIdentityAndDeclinedCasts() {
        Attribute intCol = attr("code", DataType.INTEGER);
        ToLong innerLong = new ToLong(SRC, intCol);
        ToString chained = new ToString(SRC, innerLong, null);
        assertSame(
            innerLong,
            ((StepResult.Step) CastFilterInverter.INSTANCE.invert(chained, values(DataType.KEYWORD, kw("200")))).nextExpression()
        );
        InversionOutcome chainOut = INVERTER.invert(chained, values(DataType.KEYWORD, kw("06"), kw("200")));
        assertThat(materialize(chainOut), is(new In(SRC, intCol, List.of(new Literal(SRC, 200, DataType.INTEGER)))));

        Attribute longCol = attr("l", DataType.LONG);
        Attribute kwCol = attr("s", DataType.KEYWORD);
        Constraint intVals = values(DataType.INTEGER, new Literal(SRC, 1, DataType.INTEGER));
        Constraint longVals = values(DataType.LONG, new Literal(SRC, 1L, DataType.LONG));
        Constraint dtVals = values(DataType.DATETIME, new Literal(SRC, 1L, DataType.DATETIME));

        record DeclinedCase(Expression expr, Constraint constraint) {}
        List<DeclinedCase> declined = List.of(
            new DeclinedCase(new ToInteger(SRC, longCol), intVals),
            new DeclinedCase(new ToLong(SRC, kwCol), longVals),
            new DeclinedCase(new ToDatetime(SRC, kwCol, null), dtVals),
            new DeclinedCase(new ToInteger(SRC, kwCol), intVals),
            new DeclinedCase(new ToLongBase(SRC, kwCol, new Literal(SRC, 16, DataType.INTEGER)), longVals),
            new DeclinedCase(new ToString(SRC, attr("d", DataType.DOUBLE), null), values(DataType.KEYWORD, kw("1.0"))),
            new DeclinedCase(new ToString(SRC, attr("b", DataType.BOOLEAN), null), values(DataType.KEYWORD, kw("true"))),
            new DeclinedCase(
                new ToString(SRC, attr("dt", DataType.DATETIME), null),
                values(DataType.KEYWORD, kw("2025-01-01T00:00:00.000Z"))
            ),
            new DeclinedCase(new ToDatetime(SRC, intCol, null), dtVals)
        );
        for (DeclinedCase dc : declined) {
            assertThat(dc.expr().toString(), INVERTER.invert(dc.expr(), dc.constraint()), instanceOf(InversionOutcome.Unsupported.class));
        }
    }
}
