/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDatetime;
import org.elasticsearch.xpack.esql.expression.function.scalar.date.DateTrunc;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mul;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.index.EsIndexGenerator;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.Bound;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.Constraint;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.InversionOutcome;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.RangeBounds;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.StepResult;
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.ValueSet;
import org.elasticsearch.xpack.esql.plan.logical.join.SourcePruningWalker.WalkResult;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.ConfigurationBuilder;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSIGNED_LONG;
import static org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.InversionOutcome.EMPTY;
import static org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.InversionOutcome.UNSUPPORTED;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

public class LinearScaleFilterInverterTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;
    private static final FilterExpressionInverter INVERTER = FilterExpressionInverter.production();
    private static final Configuration UTC = new ConfigurationBuilder(TEST_CFG).setting(QuerySettings.TIME_ZONE, ZoneOffset.UTC).build();
    private static final BlockFactory BLOCK_FACTORY = TestBlockFactory.getNonBreakingInstance();

    private static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(SRC, name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }

    private static Literal lit(DataType type, Object v) {
        return new Literal(SRC, v, type);
    }

    private static Constraint vs(DataType type, Object... vals) {
        return FilterExpressionInverter.valueSet(type, Arrays.stream(vals).map(v -> lit(type, v)).toList()).orElseThrow();
    }

    private static RangeBounds rb(DataType type, Object lo, boolean loInc, Object hi, boolean hiInc) {
        return (RangeBounds) FilterExpressionInverter.rangeBounds(
            type,
            lo == null ? null : new Bound(lit(type, lo), loInc),
            hi == null ? null : new Bound(lit(type, hi), hiInc)
        ).orElseThrow();
    }

    private static InversionOutcome sound(Attribute col, Constraint c) {
        return new InversionOutcome.Sound(col, c);
    }

    private record Case(String name, Expression expr, Constraint in, InversionOutcome expected) {}

    public void testDirectIntAndLongValueSetAndBounds() {
        Attribute iCol = field("i", INTEGER);
        Attribute lCol = field("l", LONG);
        Mul iMulR = new Mul(SRC, iCol, lit(INTEGER, 10));
        Mul iMulL = new Mul(SRC, lit(INTEGER, 10), iCol);
        Mul lMulR = new Mul(SRC, lCol, lit(LONG, 1000L));
        Mul lMulL = new Mul(SRC, lit(LONG, 1000L), lCol);
        Mul lMulIntR = new Mul(SRC, lCol, lit(INTEGER, 1000));
        Mul lMulIntL = new Mul(SRC, lit(INTEGER, 1000), lCol);

        for (Case c : List.of(
            new Case("int vs right", iMulR, vs(INTEGER, -20, 15, 30), sound(iCol, vs(INTEGER, -2, 3))),
            new Case("int vs left", iMulL, vs(INTEGER, 29, 30, 31), sound(iCol, vs(INTEGER, 3))),
            new Case("int vs empty", iMulR, vs(INTEGER, 1, -19), EMPTY),
            new Case("long vs right", lMulR, vs(LONG, -5000L, 42L, 7000L), sound(lCol, vs(LONG, -5L, 7L))),
            new Case("long vs left", lMulL, vs(LONG, 7000L), sound(lCol, vs(LONG, 7L))),
            new Case("long vs empty", lMulR, vs(LONG, 999L, -1001L), EMPTY),
            new Case("long*intK vs right", lMulIntR, vs(LONG, -5000L, 42L, 7000L), sound(lCol, vs(LONG, -5L, 7L))),
            new Case("intK*long vs left", lMulIntL, vs(LONG, 7000L), sound(lCol, vs(LONG, 7L))),
            new Case("int rb right", iMulR, rb(INTEGER, 20, true, 50, true), sound(iCol, rb(INTEGER, 2, true, 5, true))),
            new Case("int rb left", iMulL, rb(INTEGER, 20, false, null, false), sound(iCol, rb(INTEGER, 2, false, null, false))),
            new Case("long rb right", lMulR, rb(LONG, null, false, 5000L, true), sound(lCol, rb(LONG, null, false, 5L, true))),
            new Case("long rb left", lMulL, rb(LONG, 2000L, true, 5000L, false), sound(lCol, rb(LONG, 2L, true, 5L, false))),
            new Case("long*intK rb right", lMulIntR, rb(LONG, 2000L, true, 5000L, false), sound(lCol, rb(LONG, 2L, true, 5L, false))),
            new Case("intK*long rb left", lMulIntL, rb(LONG, null, false, 5000L, true), sound(lCol, rb(LONG, null, false, 5L, true)))
        )) {
            assertEquals(c.name(), c.expected(), INVERTER.invert(c.expr(), c.in()));
        }

        StepResult rightStep = LinearScaleFilterInverter.INSTANCE.invert(iMulR, vs(INTEGER, 20));
        assertThat(rightStep, instanceOf(StepResult.Step.class));
        assertSame(iCol, ((StepResult.Step) rightStep).nextExpression());
        StepResult leftStep = LinearScaleFilterInverter.INSTANCE.invert(lMulL, vs(LONG, 2000L));
        assertThat(leftStep, instanceOf(StepResult.Step.class));
        assertSame(lCol, ((StepResult.Step) leftStep).nextExpression());
    }

    public void testNegativeEndpointsExclusivityAndExtrema() {
        Attribute iCol = field("i", INTEGER);
        Attribute lCol = field("l", LONG);
        Mul iMul3 = new Mul(SRC, iCol, lit(INTEGER, 3));
        Mul lMul10 = new Mul(SRC, lCol, lit(LONG, 10L));

        for (Case c : List.of(
            new Case("neg inclusive", iMul3, rb(INTEGER, -7, true, -1, true), sound(iCol, rb(INTEGER, -2, true, -1, true))),
            new Case("neg exclusive mult", iMul3, rb(INTEGER, -9, false, -3, false), sound(iCol, rb(INTEGER, -3, false, -1, false))),
            new Case("neg exclusive non-mult", iMul3, rb(INTEGER, -7, false, -1, false), sound(iCol, rb(INTEGER, -2, true, -1, true))),
            new Case("neg mixed mult", iMul3, rb(INTEGER, -6, true, -3, false), sound(iCol, rb(INTEGER, -2, true, -1, false))),
            new Case("neg adjacent excl empty", iMul3, rb(INTEGER, -6, false, -3, false), EMPTY),
            new Case("pos adjacent excl empty", lMul10, rb(LONG, 20L, false, 30L, false), EMPTY),
            new Case("pos excl non-mult upper", lMul10, rb(LONG, 20L, false, 31L, false), sound(lCol, rb(LONG, 2L, false, 3L, true))),
            new Case("non-divisible ValueSet", iMul3, vs(INTEGER, -7, -6, 5, 6), sound(iCol, vs(INTEGER, -2, 2))),
            new Case(
                "int extrema K=1",
                new Mul(SRC, iCol, lit(INTEGER, 1)),
                vs(INTEGER, Integer.MIN_VALUE, Integer.MAX_VALUE),
                sound(iCol, vs(INTEGER, Integer.MIN_VALUE, Integer.MAX_VALUE))
            ),
            new Case(
                "int extrema K=2",
                new Mul(SRC, iCol, lit(INTEGER, 2)),
                vs(INTEGER, Integer.MIN_VALUE, Integer.MAX_VALUE),
                sound(iCol, vs(INTEGER, Integer.MIN_VALUE / 2))
            ),
            new Case(
                "long extrema K=2",
                new Mul(SRC, lCol, lit(LONG, 2L)),
                vs(LONG, Long.MIN_VALUE, Long.MAX_VALUE),
                sound(lCol, vs(LONG, Long.MIN_VALUE / 2L))
            ),
            new Case(
                "long extrema K=MAX",
                new Mul(SRC, lCol, lit(LONG, Long.MAX_VALUE)),
                rb(LONG, Long.MIN_VALUE, true, Long.MAX_VALUE, true),
                sound(lCol, rb(LONG, -1L, true, 1L, true))
            )
        )) {
            assertEquals(c.name(), c.expected(), INVERTER.invert(c.expr(), c.in()));
        }
    }

    public void testOverflowEdgesAndDeclinedCases() {
        Attribute iCol = field("i", INTEGER);
        Attribute lCol = field("l", LONG);
        Mul iMul3 = new Mul(SRC, iCol, lit(INTEGER, 3));
        Mul lMul3 = new Mul(SRC, lCol, lit(LONG, 3L));
        Constraint oneLong = vs(LONG, 10L);
        Constraint oneInt = vs(INTEGER, 10);

        for (Case c : List.of(
            new Case("int max incl", iMul3, rb(INTEGER, Integer.MAX_VALUE, true, null, false), EMPTY),
            new Case("int max-1 excl", iMul3, rb(INTEGER, Integer.MAX_VALUE - 1, false, null, false), EMPTY),
            new Case("int min incl", iMul3, rb(INTEGER, null, false, Integer.MIN_VALUE, true), EMPTY),
            new Case("int min+2 excl", iMul3, rb(INTEGER, null, false, -2_147_483_646, false), EMPTY),
            new Case("long max incl", lMul3, rb(LONG, Long.MAX_VALUE, true, null, false), EMPTY),
            new Case("long max-1 excl", lMul3, rb(LONG, Long.MAX_VALUE - 1L, false, null, false), EMPTY),
            new Case("long min incl", lMul3, rb(LONG, null, false, Long.MIN_VALUE, true), EMPTY),
            new Case("long min+2 excl", lMul3, rb(LONG, null, false, Long.MIN_VALUE + 2L, false), EMPTY),
            new Case("long K=1 max excl", new Mul(SRC, lCol, lit(LONG, 1L)), rb(LONG, Long.MAX_VALUE, false, null, false), EMPTY),
            new Case("long K=1 min excl", new Mul(SRC, lCol, lit(LONG, 1L)), rb(LONG, null, false, Long.MIN_VALUE, false), EMPTY),
            new Case(
                "long K=10 upper",
                new Mul(SRC, lCol, lit(LONG, 10L)),
                rb(LONG, null, false, Long.MAX_VALUE, true),
                sound(lCol, rb(LONG, null, false, Long.MAX_VALUE / 10L, true))
            ),
            new Case("K=0 long", new Mul(SRC, lCol, lit(LONG, 0L)), oneLong, UNSUPPORTED),
            new Case("K=0 int", new Mul(SRC, iCol, lit(INTEGER, 0)), oneInt, UNSUPPORTED),
            new Case("K=-2 long", new Mul(SRC, lCol, lit(LONG, -2L)), oneLong, UNSUPPORTED),
            new Case("K=MIN int", new Mul(SRC, iCol, lit(INTEGER, Integer.MIN_VALUE)), oneInt, UNSUPPORTED),
            new Case("K=MIN long", new Mul(SRC, lCol, lit(LONG, Long.MIN_VALUE)), oneLong, UNSUPPORTED),
            new Case("null K long", new Mul(SRC, lCol, lit(LONG, null)), oneLong, UNSUPPORTED),
            new Case("null K int", new Mul(SRC, iCol, lit(INTEGER, null)), oneInt, UNSUPPORTED),
            new Case("non-literal attr", new Mul(SRC, lCol, new ReferenceAttribute(SRC, "k", LONG)), oneLong, UNSUPPORTED),
            new Case("non-literal Add", new Mul(SRC, lCol, new Add(SRC, lit(LONG, 1L), lit(LONG, 2L), UTC)), oneLong, UNSUPPORTED),
            new Case("two literals", new Mul(SRC, lit(LONG, 2L), lit(LONG, 3L)), oneLong, UNSUPPORTED),
            new Case("int op under long mul", new Mul(SRC, iCol, lit(LONG, 1000L)), oneLong, UNSUPPORTED),
            new Case("long*intK K=0", new Mul(SRC, lCol, lit(INTEGER, 0)), oneLong, UNSUPPORTED),
            new Case("long*intK K=-2", new Mul(SRC, lCol, lit(INTEGER, -2)), oneLong, UNSUPPORTED),
            new Case(
                "unsigned_long gate",
                new Mul(SRC, field("u", UNSIGNED_LONG), lit(UNSIGNED_LONG, 2L)),
                vs(UNSIGNED_LONG, 4L),
                UNSUPPORTED
            )
        )) {
            assertEquals(c.name(), c.expected(), INVERTER.invert(c.expr(), c.in()));
        }

        assertEquals(
            StepResult.UNSUPPORTED,
            LinearScaleFilterInverter.INSTANCE.invert(
                new Mul(SRC, field("d", DOUBLE), lit(DOUBLE, 2.0d)),
                new ValueSet(DOUBLE, List.of(lit(DOUBLE, 4.0d)))
            )
        );
        assertEquals(StepResult.UNSUPPORTED, LinearScaleFilterInverter.INSTANCE.invert(new Add(SRC, lCol, lit(LONG, 1L), UTC), oneLong));
    }

    public void testScale2OverflowEdgeRows() {
        record EdgeCase(DataType type, Number k, Number lo, Number hi, List<Object> xs, List<Object> products) {}
        for (EdgeCase c : List.of(
            new EdgeCase(
                INTEGER,
                2,
                Integer.MIN_VALUE,
                Integer.MAX_VALUE,
                List.of(Integer.MIN_VALUE / 2 - 1, Integer.MIN_VALUE / 2, Integer.MAX_VALUE / 2, Integer.MAX_VALUE / 2 + 1),
                Arrays.asList(null, Integer.MIN_VALUE, (Integer.MAX_VALUE / 2) * 2, null)
            ),
            new EdgeCase(
                LONG,
                2L,
                Long.MIN_VALUE,
                Long.MAX_VALUE,
                List.of(Long.MIN_VALUE / 2L - 1L, Long.MIN_VALUE / 2L, Long.MAX_VALUE / 2L, Long.MAX_VALUE / 2L + 1L),
                Arrays.asList(null, Long.MIN_VALUE, (Long.MAX_VALUE / 2L) * 2L, null)
            )
        )) {
            FieldAttribute col = field("x", c.type());
            Mul mul2 = new Mul(SRC, col, lit(c.type(), c.k()));
            InversionOutcome.Sound s = (InversionOutcome.Sound) INVERTER.invert(mul2, rb(c.type(), c.lo(), true, c.hi(), true));
            Expression derivedExpr = FilterExpressionInverter.materializeTerminal(SRC, s.attribute(), s.constraint()).orElseThrow();
            try (
                Page page = singleColPage(c.xs());
                Block products = evalExpr(mul2, layout(col), page);
                Block derived = evalExpr(derivedExpr, layout(col), page)
            ) {
                for (int row = 0; row < c.xs().size(); row++) {
                    Object expected = c.products().get(row);
                    assertEquals(c.type() + " product at row " + row, expected, BlockUtils.toJavaObject(products, row));
                    assertEquals(c.type() + " derived at row " + row, expected != null, BlockUtils.toJavaObject(derived, row));
                }
            }
        }
    }

    public void testChainedDateTruncAndWalker() {
        LogicalPlan analyzed = EsqlTestUtils.analyzer()
            .configuration(UTC)
            .addIndex(
                EsIndexGenerator.esIndex(
                    "src",
                    Map.of("start", new EsField("start", LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
                )
            )
            .addIndex(
                EsIndexGenerator.esIndex(
                    "sub",
                    Map.of("sub_k", new EsField("sub_k", DATETIME, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
                )
            )
            .query(
                "FROM src | EVAL bucket = DATE_TRUNC(1 minute, TO_DATETIME(start * 1000)) | KEEP bucket "
                    + "| WHERE bucket IN (FROM sub | KEEP sub_k | LIMIT 10) | LIMIT 10"
            );
        SemiJoin join = analyzed.collect(SemiJoin.class).get(0);
        DateTrunc trunc = (DateTrunc) join.collect(Eval.class).get(0).fields().get(0).child();
        assertEquals(INTEGER, ((Mul) ((ToDatetime) trunc.field()).field()).right().dataType());
        long t5 = Instant.parse("2024-01-01T00:05:00Z").toEpochMilli();
        long t7 = Instant.parse("2024-01-01T00:07:00Z").toEpochMilli();
        WalkResult walkResult = SourcePruningWalker.walk(join, 0, List.of(lit(DATETIME, t5), lit(DATETIME, t7)), INVERTER);
        assertThat(walkResult, instanceOf(WalkResult.Sound.class));
        WalkResult.Sound sound = (WalkResult.Sound) walkResult;
        Attribute start = sound.leaf().output().get(0);
        Expression derivedCond = sound.conditions().get(0);
        assertThat(
            sound.conditions(),
            contains(
                new And(
                    SRC,
                    new GreaterThanOrEqual(SRC, start, lit(LONG, 1_704_067_500L)),
                    new LessThan(SRC, start, lit(LONG, 1_704_067_680L))
                )
            )
        );

        Expression exactCond = new In(SRC, trunc, List.of(lit(DATETIME, t5), lit(DATETIME, t7)));
        record ChainRow(long startSec, boolean expectExact, boolean expectDerived) {}
        List<ChainRow> chainRows = List.of(
            new ChainRow(Instant.parse("2024-01-01T00:05:15Z").getEpochSecond(), true, true),
            new ChainRow(Instant.parse("2024-01-01T00:06:30Z").getEpochSecond(), false, true),
            new ChainRow(Instant.parse("2024-01-01T00:07:45Z").getEpochSecond(), true, true)
        );
        try (
            Page page = singleColPage(chainRows.stream().<Object>map(ChainRow::startSec).toList());
            Block exact = evalExpr(exactCond, layout(start), page);
            Block derived = evalExpr(derivedCond, layout(start), page)
        ) {
            for (int row = 0; row < chainRows.size(); row++) {
                ChainRow spec = chainRows.get(row);
                assertEquals("exact at " + spec.startSec(), spec.expectExact(), BlockUtils.toJavaObject(exact, row));
                assertEquals("derived at " + spec.startSec(), spec.expectDerived(), BlockUtils.toJavaObject(derived, row));
            }
        }

        FieldAttribute intCol = field("i", INTEGER);
        Alias scaledInt = new Alias(SRC, "scaled_i", new Mul(SRC, lit(INTEGER, 10), intCol));
        Attribute rightInt = new ReferenceAttribute(SRC, "rk", INTEGER);
        SemiJoin intJoin = new SemiJoin(
            SRC,
            new Eval(SRC, new LocalRelation(SRC, List.of(intCol), EmptyLocalSupplier.EMPTY), List.of(scaledInt)),
            new LocalRelation(SRC, List.of(rightInt), EmptyLocalSupplier.EMPTY),
            List.of(scaledInt.toAttribute()),
            List.of(rightInt)
        );
        WalkResult intWalk = SourcePruningWalker.walk(intJoin, 0, List.of(lit(INTEGER, 15), lit(INTEGER, 20)), INVERTER);
        assertThat(intWalk, instanceOf(WalkResult.Sound.class));
        assertThat(((WalkResult.Sound) intWalk).conditions(), contains(new In(SRC, intCol, List.of(lit(INTEGER, 2)))));
        assertThat(SourcePruningWalker.walk(intJoin, 0, List.of(lit(INTEGER, 15)), INVERTER), is(WalkResult.EMPTY));
    }

    private static Layout layout(Attribute attr) {
        return new Layout.Builder().append(attr).build();
    }

    private static Page singleColPage(List<Object> values) {
        return new Page(BlockUtils.fromList(BLOCK_FACTORY, values.stream().map(List::of).toList()));
    }

    private static Block evalExpr(Expression exp, Layout layout, Page page) {
        DriverContext ctx = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, BLOCK_FACTORY, null);
        ExpressionEvaluator.Factory evalFactory = EvalMapper.toEvaluator(FoldContext.small(), exp, layout);
        try (ExpressionEvaluator evaluator = evalFactory.get(ctx)) {
            return evaluator.eval(page);
        } finally {
            ctx.finish();
        }
    }
}
