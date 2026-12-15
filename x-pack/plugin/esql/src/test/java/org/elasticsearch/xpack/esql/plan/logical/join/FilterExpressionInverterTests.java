/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDatetime;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.expression.function.scalar.date.DateTrunc;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mul;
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
import org.elasticsearch.xpack.esql.plan.logical.join.FilterExpressionInverter.ValueSet;

import java.time.Period;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

public class FilterExpressionInverterTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;

    private static Attribute attr(String name, DataType type) {
        return new ReferenceAttribute(SRC, name, type);
    }

    public void testEmptyProductionRegistry() {
        Attribute col = attr("col", DataType.LONG);
        Constraint vs = FilterExpressionInverter.valueSet(DataType.LONG, List.of(new Literal(SRC, 10L, DataType.LONG))).orElseThrow();

        var bareOutcome = FilterExpressionInverter.production().invert(col, vs);
        assertThat(bareOutcome, instanceOf(InversionOutcome.Sound.class));
        assertThat(((InversionOutcome.Sound) bareOutcome).attribute(), is(col));

        Expression unsupported = new Add(SRC, col, new Literal(SRC, 1000L, DataType.LONG), null);
        assertThat(FilterExpressionInverter.production().invert(unsupported, vs), instanceOf(InversionOutcome.Unsupported.class));
    }

    public void testCompositeChainWithTypedIntermediateBounds() {
        Attribute start = attr("start", DataType.LONG);
        Mul scaled = new Mul(SRC, start, new Literal(SRC, 1000L, DataType.LONG));
        ToDatetime toDt = new ToDatetime(SRC, scaled, null);
        DateTrunc trunc = new DateTrunc(SRC, new Literal(SRC, Period.ofDays(1), DataType.DATE_PERIOD), toDt, null);

        FilterExpressionInverter.Rule truncRule = (expr, constraint) -> {
            if (expr instanceof DateTrunc dt && constraint instanceof ValueSet vs && vs.dataType() == DataType.DATETIME) {
                long minMs = vs.values().stream().mapToLong(l -> (long) l.value()).min().orElseThrow();
                long maxMs = vs.values().stream().mapToLong(l -> (long) l.value()).max().orElseThrow() + 86_400_000L;
                return StepResult.step(
                    dt.children().get(1),
                    RangeBounds.between(
                        DataType.DATETIME,
                        new Literal(SRC, minMs, DataType.DATETIME),
                        true,
                        new Literal(SRC, maxMs, DataType.DATETIME),
                        false
                    )
                );
            }
            return StepResult.UNSUPPORTED;
        };

        FilterExpressionInverter.Rule toDatetimeRule = (expr, constraint) -> {
            if (expr instanceof ToDatetime td && constraint instanceof RangeBounds rb && rb.dataType() == DataType.DATETIME) {
                return StepResult.step(
                    td.field(),
                    RangeBounds.between(
                        DataType.LONG,
                        new Literal(SRC, (long) rb.lower().value().value(), DataType.LONG),
                        rb.lower().inclusive(),
                        new Literal(SRC, (long) rb.upper().value().value(), DataType.LONG),
                        rb.upper().inclusive()
                    )
                );
            }
            return StepResult.UNSUPPORTED;
        };

        FilterExpressionInverter.Rule scaleRule = (expr, constraint) -> {
            if (expr instanceof Mul mul
                && mul.right() instanceof Literal lit
                && lit.value() instanceof Long k
                && constraint instanceof RangeBounds rb
                && rb.dataType() == DataType.LONG) {
                return StepResult.step(
                    mul.left(),
                    RangeBounds.between(
                        DataType.LONG,
                        new Literal(SRC, (long) rb.lower().value().value() / k, DataType.LONG),
                        rb.lower().inclusive(),
                        new Literal(SRC, (long) rb.upper().value().value() / k, DataType.LONG),
                        rb.upper().inclusive()
                    )
                );
            }
            return StepResult.UNSUPPORTED;
        };

        FilterExpressionInverter inverter = FilterExpressionInverter.of(truncRule, toDatetimeRule, scaleRule);
        Constraint initial = FilterExpressionInverter.valueSet(
            DataType.DATETIME,
            List.of(new Literal(SRC, 1_700_006_400_000L, DataType.DATETIME), new Literal(SRC, 1_700_092_800_000L, DataType.DATETIME))
        ).orElseThrow();

        InversionOutcome outcome = inverter.invert(trunc, initial);
        assertThat(outcome, instanceOf(InversionOutcome.Sound.class));
        InversionOutcome.Sound sound = (InversionOutcome.Sound) outcome;
        assertThat(sound.attribute(), is(start));
        assertThat(sound.constraint(), instanceOf(RangeBounds.class));

        RangeBounds rb = (RangeBounds) sound.constraint();
        assertEquals(1_700_006_400L, rb.lower().value().value());
        assertTrue(rb.lower().inclusive());
        assertEquals(1_700_179_200L, rb.upper().value().value());
        assertFalse(rb.upper().inclusive());

        Expression terminal = FilterExpressionInverter.materializeTerminal(SRC, start, rb).orElseThrow();
        assertThat(
            terminal,
            is(
                new And(
                    SRC,
                    new GreaterThanOrEqual(SRC, start, new Literal(SRC, 1_700_006_400L, DataType.LONG)),
                    new LessThan(SRC, start, new Literal(SRC, 1_700_179_200L, DataType.LONG))
                )
            )
        );
    }

    public void testEmptyVsUnsupportedOutcome() {
        Attribute col = attr("col", DataType.INTEGER);
        Mul computed = new Mul(SRC, col, new Literal(SRC, 2, DataType.INTEGER));
        Constraint vs = FilterExpressionInverter.valueSet(DataType.INTEGER, List.of(new Literal(SRC, 3, DataType.INTEGER))).orElseThrow();

        assertThat(
            FilterExpressionInverter.of((expr, c) -> StepResult.EMPTY).invert(computed, vs),
            instanceOf(InversionOutcome.Empty.class)
        );
        assertThat(
            FilterExpressionInverter.of((expr, c) -> StepResult.UNSUPPORTED).invert(computed, vs),
            instanceOf(InversionOutcome.Unsupported.class)
        );
    }

    public void testStepContractRejectsNonOperandMismatchedTypeAndMalformedStep() {
        Attribute col = attr("col", DataType.LONG);
        Attribute sibling = attr("sibling", DataType.LONG);
        Mul computed = new Mul(SRC, col, new Literal(SRC, 2L, DataType.LONG));
        Constraint longVs = FilterExpressionInverter.valueSet(DataType.LONG, List.of(new Literal(SRC, 4L, DataType.LONG))).orElseThrow();

        // Same expression, larger expression, and unrelated same-typed sibling attribute all violate operand selection.
        assertThat(
            FilterExpressionInverter.of((expr, c) -> StepResult.step(expr, c)).invert(computed, longVs),
            instanceOf(InversionOutcome.Unsupported.class)
        );
        Add larger = new Add(SRC, computed, new Literal(SRC, 1L, DataType.LONG), null);
        assertThat(
            FilterExpressionInverter.of((expr, c) -> StepResult.step(larger, c)).invert(computed, longVs),
            instanceOf(InversionOutcome.Unsupported.class)
        );
        assertThat(
            FilterExpressionInverter.of((expr, c) -> StepResult.step(sibling, c)).invert(computed, longVs),
            instanceOf(InversionOutcome.Unsupported.class)
        );

        // Input type mismatch fails on entry without invoking any rule.
        Constraint intVs = FilterExpressionInverter.valueSet(DataType.INTEGER, List.of(new Literal(SRC, 4, DataType.INTEGER)))
            .orElseThrow();
        AtomicBoolean invoked = new AtomicBoolean();
        FilterExpressionInverter typeGuardInverter = FilterExpressionInverter.of((expr, c) -> {
            invoked.set(true);
            return StepResult.step(col, c);
        });
        assertThat(typeGuardInverter.invert(computed, intVs), instanceOf(InversionOutcome.Unsupported.class));
        assertFalse(invoked.get());

        // Stub returning malformed payloads (wrong boxed type, NaN, or collection) fails closed after step.
        List<Constraint> badLongResults = List.of(
            new ValueSet(DataType.LONG, List.of(new Literal(SRC, 1.0d, DataType.LONG))),
            new ValueSet(DataType.LONG, List.of(new Literal(SRC, List.of(1L, 2L), DataType.LONG))),
            RangeBounds.between(DataType.LONG, new Literal(SRC, Double.NaN, DataType.LONG), true, new Literal(SRC, 5L, DataType.LONG), true)
        );
        for (Constraint bad : badLongResults) {
            assertThat(
                FilterExpressionInverter.of((expr, c) -> StepResult.step(col, bad)).invert(computed, longVs),
                instanceOf(InversionOutcome.Unsupported.class)
            );
        }

        // Matching operand type and child identity: rejected VERSION and negative DATE_NANOS step outputs still fail closed.
        Attribute versionCol = attr("version_col", DataType.VERSION);
        ToString toKeyword = new ToString(SRC, versionCol, null);
        Constraint kwVs = FilterExpressionInverter.valueSet(
            DataType.KEYWORD,
            List.of(new Literal(SRC, new BytesRef("1.2.3"), DataType.KEYWORD))
        ).orElseThrow();
        List<Constraint> badVersionResults = List.of(
            new ValueSet(DataType.VERSION, List.of(new Literal(SRC, new BytesRef("1.2.3"), DataType.VERSION))),
            new ValueSet(DataType.VERSION, List.of(new Literal(SRC, new BytesRef(new byte[] { 1 }), DataType.VERSION)))
        );
        for (Constraint bad : badVersionResults) {
            assertThat(
                FilterExpressionInverter.of((expr, c) -> StepResult.step(toKeyword.field(), bad)).invert(toKeyword, kwVs),
                instanceOf(InversionOutcome.Unsupported.class)
            );
        }

        Attribute nanosCol = attr("nanos_col", DataType.DATE_NANOS);
        ToDatetime toDt = new ToDatetime(SRC, nanosCol, null);
        Constraint dtVs = FilterExpressionInverter.valueSet(DataType.DATETIME, List.of(new Literal(SRC, 1_000L, DataType.DATETIME)))
            .orElseThrow();
        List<Constraint> badNanosResults = List.of(
            new ValueSet(DataType.DATE_NANOS, List.of(new Literal(SRC, -1L, DataType.DATE_NANOS))),
            RangeBounds.between(
                DataType.DATE_NANOS,
                new Literal(SRC, -1L, DataType.DATE_NANOS),
                true,
                new Literal(SRC, 10L, DataType.DATE_NANOS),
                true
            )
        );
        for (Constraint bad : badNanosResults) {
            assertThat(
                FilterExpressionInverter.of((expr, c) -> StepResult.step(toDt.field(), bad)).invert(toDt, dtVs),
                instanceOf(InversionOutcome.Unsupported.class)
            );
        }
    }

    public void testCanonicalPayloadValidationAndMaterialization() {
        BytesRef bytes = new BytesRef("abc");
        BytesRef ipBytes = new BytesRef(new byte[16]);

        // All supported canonical scalar types succeed in ValueSet (and RangeBounds except BOOLEAN).
        List<Literal> validScalars = List.of(
            new Literal(SRC, true, DataType.BOOLEAN),
            new Literal(SRC, 1, DataType.INTEGER),
            new Literal(SRC, 2L, DataType.LONG),
            new Literal(SRC, 3L, DataType.UNSIGNED_LONG),
            new Literal(SRC, 1_000L, DataType.DATETIME),
            new Literal(SRC, 0L, DataType.DATE_NANOS),
            new Literal(SRC, 1_000_000L, DataType.DATE_NANOS),
            new Literal(SRC, DateUtils.MAX_NANOSECOND, DataType.DATE_NANOS),
            new Literal(SRC, bytes, DataType.KEYWORD),
            new Literal(SRC, bytes, DataType.TEXT),
            new Literal(SRC, ipBytes, DataType.IP)
        );
        for (Literal lit : validScalars) {
            assertTrue(FilterExpressionInverter.valueSet(lit.dataType(), List.of(lit)).isPresent());
            assertEquals(
                lit.dataType() != DataType.BOOLEAN,
                FilterExpressionInverter.rangeBounds(lit.dataType(), new Bound(lit, true), null).isPresent()
            );
        }

        // Reject DOUBLE, NaN, NULL, empty, collections, wrong boxed types, non-16-byte IP, VERSION, and negative DATE_NANOS.
        List<Literal> malformedLiterals = List.of(
            new Literal(SRC, 1.0d, DataType.DOUBLE),
            new Literal(SRC, Double.NaN, DataType.DOUBLE),
            new Literal(SRC, Double.NaN, DataType.LONG),
            new Literal(SRC, 1.0d, DataType.LONG),
            new Literal(SRC, 1, DataType.LONG),
            new Literal(SRC, List.of(1L, 2L), DataType.LONG),
            new Literal(SRC, null, DataType.INTEGER),
            new Literal(SRC, null, DataType.NULL),
            new Literal(SRC, new BytesRef("short"), DataType.IP),
            new Literal(SRC, new BytesRef("1.2.3"), DataType.VERSION),
            new Literal(SRC, new BytesRef(new byte[] { 1 }), DataType.VERSION),
            new Literal(SRC, -1L, DataType.DATE_NANOS),
            new Literal(SRC, Long.MIN_VALUE, DataType.DATE_NANOS)
        );
        for (Literal bad : malformedLiterals) {
            assertFalse(FilterExpressionInverter.valueSet(bad.dataType(), List.of(bad)).isPresent());
            assertFalse(FilterExpressionInverter.rangeBounds(bad.dataType(), new Bound(bad, true), null).isPresent());
        }
        assertFalse(FilterExpressionInverter.valueSet(DataType.INTEGER, List.of()).isPresent());
        assertFalse(FilterExpressionInverter.rangeBounds(DataType.LONG, null, null).isPresent());

        // Materialization checks leaf type match and operator shapes.
        Attribute intCol = attr("i", DataType.INTEGER);
        Literal lo = new Literal(SRC, 1, DataType.INTEGER);
        Literal hi = new Literal(SRC, 10, DataType.INTEGER);
        assertThat(
            FilterExpressionInverter.materializeTerminal(
                SRC,
                intCol,
                FilterExpressionInverter.valueSet(DataType.INTEGER, List.of(lo, hi)).orElseThrow()
            ).orElseThrow(),
            is(new In(SRC, intCol, List.of(lo, hi)))
        );
        assertThat(
            FilterExpressionInverter.materializeTerminal(
                SRC,
                intCol,
                FilterExpressionInverter.rangeBounds(DataType.INTEGER, new Bound(lo, false), null).orElseThrow()
            ).orElseThrow(),
            is(new GreaterThan(SRC, intCol, lo))
        );
        assertThat(
            FilterExpressionInverter.materializeTerminal(
                SRC,
                intCol,
                FilterExpressionInverter.rangeBounds(DataType.INTEGER, null, new Bound(hi, true)).orElseThrow()
            ).orElseThrow(),
            is(new LessThanOrEqual(SRC, intCol, hi))
        );
        assertTrue(
            FilterExpressionInverter.materializeTerminal(
                SRC,
                attr("l", DataType.LONG),
                FilterExpressionInverter.valueSet(DataType.INTEGER, List.of(lo)).orElseThrow()
            ).isEmpty()
        );
        assertTrue(
            FilterExpressionInverter.materializeTerminal(
                SRC,
                attr("l", DataType.LONG),
                new ValueSet(DataType.LONG, List.of(new Literal(SRC, 1.0d, DataType.LONG)))
            ).isEmpty()
        );
    }
}
