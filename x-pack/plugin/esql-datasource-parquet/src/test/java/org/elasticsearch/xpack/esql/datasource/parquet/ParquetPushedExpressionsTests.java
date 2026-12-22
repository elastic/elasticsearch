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
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.datasources.pushdown.PatternPrefixBound;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.expression.function.scalar.ip.CIDRMatch;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvContains;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvGreater;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvLess;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvRLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Concat;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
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
import org.junit.Before;

import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.parquet.schema.LogicalTypeAnnotation.dateType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.decimalType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.float16Type;
import static org.apache.parquet.schema.LogicalTypeAnnotation.intType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.stringType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.timeType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.timestampType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.DOUBLE;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT96;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

/**
 * Tests for {@link ParquetPushedExpressions#toFilterPredicate(MessageType)} verifying
 * schema-aware translation of DATETIME columns across different Parquet physical types.
 */
public class ParquetPushedExpressionsTests extends ESTestCase {

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() throws Exception {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    // --- TIMESTAMP_MILLIS (INT64) ---

    public void testToFilterPredicateTimestampMillis() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ts")
            .named("test");

        long millis = 1700000000000L;
        Expression expr = eq("ts", DataType.DATETIME, millis);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("1700000000000"));
    }

    // --- TIMESTAMP_MICROS (INT64) ---

    public void testToFilterPredicateTimestampMicros() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test");

        long millis = 1700000000000L;
        Expression expr = eq("ts", DataType.DATETIME, millis);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(millis * 1000)));
    }

    // --- Declared LONG over a TIMESTAMP column (unit mismatch) ---

    /**
     * A column DECLARED as {@code long} over a physical {@code TIMESTAMP(MICROS)} decodes through the temporal
     * path, which scales micros to epoch-nanos — so the block value is 1000x the raw value the row-group
     * statistics hold. Pushing that nanos literal against the raw micros stats prunes row groups that genuinely
     * match, losing rows (RECHECK cannot resurrect a row group that was never read). We decline instead.
     */
    public void testDeclaredLongOverTimestampMicrosDeclinesPushdown() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test");

        // The value a declared-long read of a 1_600_000_000_000_000-micros row actually yields.
        long nanos = 1_600_000_000_000_000_000L;
        Expression expr = eq("ts", DataType.LONG, nanos);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        assertNull("declared long over TIMESTAMP(MICROS) must not push a raw predicate", pushed.toFilterPredicate(schema));
    }

    /** A declared {@code long} over a plain (un-annotated) INT64 still pushes — the decline is scoped to timestamps. */
    public void testDeclaredLongOverPlainInt64StillPushes() {
        MessageType schema = Types.buildMessage().required(INT64).named("n").named("test");

        Expression expr = eq("n", DataType.LONG, 42L);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull("a plain INT64 column must still push", fp);
        assertThat(fp.toString(), containsString("42"));
    }

    /** The IN path has the same unit hazard as the comparison path: a declared long over TIMESTAMP(MICROS) must decline. */
    public void testDeclaredLongInOverTimestampMicrosDeclinesPushdown() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test");

        Expression inExpr = new In(Source.EMPTY, attr("ts", DataType.LONG), List.of(lit(1600000000000000000L, DataType.LONG)));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(inExpr));

        assertNull("declared long IN over TIMESTAMP(MICROS) must not push a raw predicate", pushed.toFilterPredicate(schema));
    }

    /**
     * A declared {@code long} over a physical {@code DATE} (INT32, days) decodes to epoch-millis (days x 86_400_000)
     * while the stats are day-valued — same 1000x-class unit mismatch. Comparison and IN must both decline.
     */
    public void testDeclaredLongOverDateDeclinesPushdown() {
        MessageType schema = Types.buildMessage().required(INT32).as(dateType()).named("d").named("test");

        // A sub-2^31 millis literal (~1970-01-01T12:00) DOES narrow to int32, so without the guard it would push
        // `d == 43200000` against day-valued stats and mis-prune — the value must be small enough to reach the push.
        Expression cmp = eq("d", DataType.LONG, 43200000L);
        assertNull("declared long over DATE must not push", new ParquetPushedExpressions(List.of(cmp)).toFilterPredicate(schema));

        Expression inExpr = new In(Source.EMPTY, attr("d", DataType.LONG), List.of(lit(43200000L, DataType.LONG)));
        assertNull("declared long IN over DATE must not push", new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema));
    }

    /**
     * A physical {@code TIME(MICROS)} column infers to {@code long} and decodes x1000 to nanos-of-day while its
     * stats stay in micros — the same unit-mismatch class, so a LONG predicate over it must decline. {@code TIME(MILLIS)}
     * stays pushable (identity widen; see {@code testTimeMillisAnalogousInt32WidenToLongIsPushed}).
     */
    public void testLongOverTimeMicrosDeclinesPushdown() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("t")
            .named("test");

        Expression cmp = eq("t", DataType.LONG, 43_200_000_000L);
        assertNull("long over TIME(MICROS) must not push", new ParquetPushedExpressions(List.of(cmp)).toFilterPredicate(schema));

        Expression inExpr = new In(Source.EMPTY, attr("t", DataType.LONG), List.of(lit(43_200_000_000L, DataType.LONG)));
        assertNull("long IN over TIME(MICROS) must not push", new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema));
    }

    /**
     * Only the scaling {@code MICROS} unit needs the decline: a declared {@code long} over {@code TIMESTAMP(MILLIS)}
     * or {@code TIMESTAMP(NANOS)} is an identity read (block value == raw stat), so those still push — declining them
     * would be a needless lost-pruning cost (reviewer note on the guard's over-declining).
     */
    public void testTimestampMillisAndNanosDeclaredLongStillPush() {
        for (LogicalTypeAnnotation.TimeUnit unit : new LogicalTypeAnnotation.TimeUnit[] {
            LogicalTypeAnnotation.TimeUnit.MILLIS,
            LogicalTypeAnnotation.TimeUnit.NANOS }) {
            MessageType schema = Types.buildMessage().required(INT64).as(timestampType(true, unit)).named("t").named("test");
            FilterPredicate fp = new ParquetPushedExpressions(List.of(eq("t", DataType.LONG, 1_600_000_000_000L))).toFilterPredicate(
                schema
            );
            assertNotNull("declared long over TIMESTAMP(" + unit + ") is identity and must still push", fp);
            assertThat(fp.toString(), containsString("1600000000000"));
        }
    }

    /** A plain INT64 IN still pushes — the decline is scoped to temporal-annotated columns. */
    public void testPlainInt64InStillPushes() {
        MessageType schema = Types.buildMessage().required(INT64).named("n").named("test");

        Expression inExpr = new In(Source.EMPTY, attr("n", DataType.LONG), List.of(lit(7L, DataType.LONG), lit(9L, DataType.LONG)));
        FilterPredicate fp = new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema);
        assertNotNull("a plain INT64 IN must still push", fp);
    }

    // --- Declared LONG/INTEGER over a DECIMAL(scale>0) column (scale mismatch) ---

    /**
     * A declared {@code long} over a physical {@code DECIMAL(scale=2)} INT64 decodes to {@code unscaled / 100}
     * (accepted only when that double is an exact whole number) while the raw footer statistics hold the unscaled
     * integer — an implicit ÷100. Pushing a raw long literal against those stats mis-prunes, so comparison and IN
     * must both decline.
     */
    public void testDeclaredLongOverDecimalScaledDeclinesPushdown() {
        MessageType schema = Types.buildMessage().required(INT64).as(decimalType(2, 18)).named("amt").named("test");

        Expression cmp = eq("amt", DataType.LONG, 12L);
        assertNull(
            "declared long over DECIMAL(scale>0) must not push",
            new ParquetPushedExpressions(List.of(cmp)).toFilterPredicate(schema)
        );

        Expression inExpr = new In(Source.EMPTY, attr("amt", DataType.LONG), List.of(lit(12L, DataType.LONG)));
        assertNull(
            "declared long IN over DECIMAL(scale>0) must not push",
            new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema)
        );
    }

    /** A {@code DECIMAL(scale=0)} is an integer decode (block == raw), so the guard must NOT decline — pruning stays correct. */
    public void testDeclaredLongOverDecimalScaleZeroStillPushes() {
        MessageType schema = Types.buildMessage().required(INT64).as(decimalType(0, 18)).named("amt").named("test");

        FilterPredicate fp = new ParquetPushedExpressions(List.of(eq("amt", DataType.LONG, 12L))).toFilterPredicate(schema);
        assertNotNull("declared long over DECIMAL(scale=0) is identity and must still push", fp);
        assertThat(fp.toString(), containsString("12"));
    }

    // --- Declared INTEGER over a unit-transformed INT32 column ---

    /**
     * A declared {@code integer} over a physical {@code DATE}(INT32) column decodes days→millis (×86_400_000) then
     * narrows to int, while the stats stay day-valued — the same class of mismatch the LONG path guards. The INTEGER
     * comparison and IN arms must consult the guard and decline. A sub-2^31 millis literal is used so it would
     * otherwise reach the push.
     */
    public void testDeclaredIntegerOverDateInt32DeclinesPushdown() {
        MessageType schema = Types.buildMessage().required(INT32).as(dateType()).named("d").named("test");

        Expression cmp = eq("d", DataType.INTEGER, 86_400_000); // one day in millis, fits int32
        assertNull("declared integer over DATE must not push", new ParquetPushedExpressions(List.of(cmp)).toFilterPredicate(schema));

        Expression inExpr = new In(Source.EMPTY, attr("d", DataType.INTEGER), List.of(lit(86_400_000, DataType.INTEGER)));
        assertNull("declared integer IN over DATE must not push", new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema));
    }

    /** The INTEGER decline is scoped to unit-transformed columns; a plain INT32 still pushes. */
    public void testDeclaredIntegerOverPlainInt32StillPushes() {
        MessageType schema = Types.buildMessage().required(INT32).named("n").named("test");

        FilterPredicate fp = new ParquetPushedExpressions(List.of(eq("n", DataType.INTEGER, 42))).toFilterPredicate(schema);
        assertNotNull("declared integer over a plain INT32 must still push", fp);
        assertThat(fp.toString(), containsString("42"));
    }

    /** A declared {@code integer} over a physical {@code DECIMAL(INT32, scale>0)} column decodes ÷10^scale, so it declines. */
    public void testDeclaredIntegerOverDecimalInt32ScaledDeclinesPushdown() {
        MessageType schema = Types.buildMessage().required(INT32).as(decimalType(2, 9)).named("amt").named("test");

        assertNull(
            "declared integer over DECIMAL(INT32, scale>0) must not push",
            new ParquetPushedExpressions(List.of(eq("amt", DataType.INTEGER, 12))).toFilterPredicate(schema)
        );
    }

    /** {@code IN} over a declared integer routes through translateIntIn: it declines over DATE and pushes over a plain INT32. */
    public void testDeclaredIntegerInConsultsGuard() {
        MessageType dateSchema = Types.buildMessage().required(INT32).as(dateType()).named("d").named("test");
        Expression inOverDate = new In(
            Source.EMPTY,
            attr("d", DataType.INTEGER),
            List.of(lit(86_400_000, DataType.INTEGER), lit(172_800_000, DataType.INTEGER))
        );
        assertNull(
            "declared integer IN over DATE must not push",
            new ParquetPushedExpressions(List.of(inOverDate)).toFilterPredicate(dateSchema)
        );

        MessageType plainSchema = Types.buildMessage().required(INT32).named("n").named("test");
        Expression inOverPlain = new In(
            Source.EMPTY,
            attr("n", DataType.INTEGER),
            List.of(lit(7, DataType.INTEGER), lit(9, DataType.INTEGER))
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(inOverPlain)).toFilterPredicate(plainSchema);
        assertNotNull("declared integer IN over a plain INT32 must still push", fp);
    }

    /**
     * Direct pin for the single-home decline inventory {@link ParquetColumnDecoding#integralDecodeScalesRelativeToRawStats}
     * that {@code pushDeclinedForUnitMismatch} delegates to: it must flag exactly the annotations whose integral decode
     * scales relative to the raw footer stats, and nothing else.
     */
    public void testIntegralDecodeScalesInventory() {
        assertTrue(ParquetColumnDecoding.integralDecodeScalesRelativeToRawStats(dateType()));
        assertTrue(
            ParquetColumnDecoding.integralDecodeScalesRelativeToRawStats(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
        );
        assertTrue(
            ParquetColumnDecoding.integralDecodeScalesRelativeToRawStats(
                LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MICROS)
            )
        );
        assertTrue(ParquetColumnDecoding.integralDecodeScalesRelativeToRawStats(decimalType(2, 9)));

        assertFalse(
            ParquetColumnDecoding.integralDecodeScalesRelativeToRawStats(timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
        );
        assertFalse(
            ParquetColumnDecoding.integralDecodeScalesRelativeToRawStats(timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
        );
        assertFalse(ParquetColumnDecoding.integralDecodeScalesRelativeToRawStats(decimalType(0, 9)));
        assertFalse(ParquetColumnDecoding.integralDecodeScalesRelativeToRawStats(null));
    }

    // --- TIMESTAMP_NANOS (INT64) ---

    public void testToFilterPredicateTimestampNanos() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("ts")
            .named("test");

        long millis = 1700000000000L;
        Expression expr = eq("ts", DataType.DATETIME, millis);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(millis * 1_000_000)));
    }

    // --- DATE_NANOS pushdown (production path for timestamp[us]/[ns]) ---

    public void testToFilterPredicateDateNanosOnNanosColumnIsExact() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("ts")
            .named("test");

        long nanos = 1_700_000_000_123_456_789L;
        Expression expr = eq("ts", DataType.DATE_NANOS, nanos);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(nanos)));
    }

    public void testToFilterPredicateDateNanosOnMicrosColumnScalesToMicros() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test");

        long nanos = 1_700_000_000_123_456_000L; // exact multiple of 1_000 ns
        long expectedMicros = nanos / 1_000;
        Expression expr = eq("ts", DataType.DATE_NANOS, nanos);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(expectedMicros)));
    }

    public void testToFilterPredicateDateNanosMicrosGreaterThanRoundsOutward() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test");

        long nanos = 1_700_000_000_123_456_789L; // not a multiple of 1_000 ns
        // GT widens downward (floorDiv) so no matching micro is excluded (pushdown is RECHECK).
        long expectedMicros = Math.floorDiv(nanos, 1_000L);
        Expression expr = new GreaterThan(Source.EMPTY, attr("ts", DataType.DATE_NANOS), lit(nanos, DataType.DATE_NANOS), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(expectedMicros)));
    }

    public void testToFilterPredicateDateNanosMicrosEqNonDivisibleSkipsPushdown() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test");

        long nanos = 1_700_000_000_123_456_789L; // not a multiple of 1_000 ns: no micro equals it exactly
        Expression expr = eq("ts", DataType.DATE_NANOS, nanos);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        // No predicate is pushed; the scan + FilterExec recheck still yields the correct (empty) result.
        assertNull(pushed.toFilterPredicate(schema));
    }

    public void testToFilterPredicateInListOnDateNanosMicros() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test");

        long nanos1 = 1_000_000L; // 1_000 micros
        long nanos2 = 2_000_000L; // 2_000 micros
        Expression inExpr = new In(
            Source.EMPTY,
            attr("ts", DataType.DATE_NANOS),
            List.of(lit(nanos1, DataType.DATE_NANOS), lit(nanos2, DataType.DATE_NANOS))
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(inExpr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        String repr = fp.toString();
        assertThat(repr, containsString(String.valueOf(nanos1 / 1_000)));
        assertThat(repr, containsString(String.valueOf(nanos2 / 1_000)));
    }

    // --- Declared DATE_NANOS over other physical units (newly reachable: date_nanos is declarable) ---

    /**
     * A column DECLARED {@code date_nanos} over a physical {@code TIMESTAMP(MILLIS)} column decodes each stored
     * milli as {@code t x 1_000_000} nanos (the {@code DATETIME -> DATE_NANOS} coercion), so the raw footer
     * statistics are 10^6 smaller than the query literal. Without the unit allow-list the divisor fell through
     * to 1 and the raw NANOS literal was pushed against MILLIS stats: {@code WHERE ts > <instant>} pruned every
     * row group and returned silently empty results — pruning is unrecoverable, RECHECK only re-filters rows
     * that were read. The guard pushes the bound converted to the stored milli unit, rounded outward.
     */
    public void testDeclaredDateNanosOverTimestampMillisPushesMillisBound() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ts")
            .named("test");

        long nanos = 1_700_000_000_123_456_789L; // not a milli tick: GT must floor to the stored unit
        long expectedMillis = Math.floorDiv(nanos, 1_000_000L);
        Expression expr = new GreaterThan(Source.EMPTY, attr("ts", DataType.DATE_NANOS), lit(nanos, DataType.DATE_NANOS), null);
        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull("declared date_nanos over TIMESTAMP(MILLIS) pushes the millis-converted bound", fp);
        assertThat(fp.toString(), containsString(String.valueOf(expectedMillis)));
        // The load-bearing red-without-the-guard assertion: the raw nanos literal must never reach the footer.
        assertThat(fp.toString(), not(containsString(String.valueOf(nanos))));
    }

    /** The Range path (both bounds) rides buildDateNanosPredicate and must convert both bounds to millis. */
    public void testDeclaredDateNanosRangeOverTimestampMillisConvertsBothBounds() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ts")
            .named("test");

        long lowerNanos = 1_700_000_000_000_000_000L; // exact milli ticks: GTE/LTE stay exact
        long upperNanos = 1_700_000_100_000_000_000L;
        Expression range = new Range(
            Source.EMPTY,
            attr("ts", DataType.DATE_NANOS),
            lit(lowerNanos, DataType.DATE_NANOS),
            true,
            lit(upperNanos, DataType.DATE_NANOS),
            true,
            ZoneOffset.UTC
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(range)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(lowerNanos / 1_000_000L)));
        assertThat(fp.toString(), containsString(String.valueOf(upperNanos / 1_000_000L)));
        // RED without the guard: the raw nanos bounds would appear verbatim.
        assertThat(fp.toString(), not(containsString(String.valueOf(lowerNanos))));
        assertThat(fp.toString(), not(containsString(String.valueOf(upperNanos))));
    }

    /**
     * The IN path has the same unit hazard: elements convert to the stored milli unit; an element that is not
     * an exact milli tick can never match a stored value and is dropped from the pushed set (a correct subset).
     */
    public void testDeclaredDateNanosInOverTimestampMillisConvertsAndDropsNonTicks() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ts")
            .named("test");

        long tick = 1_700_000_000_123_000_000L;    // exact milli tick -> pushed as 1_700_000_000_123
        long nonTick = 1_700_000_000_123_456_789L; // no stored milli equals it -> dropped
        Expression inExpr = new In(
            Source.EMPTY,
            attr("ts", DataType.DATE_NANOS),
            List.of(lit(tick, DataType.DATE_NANOS), lit(nonTick, DataType.DATE_NANOS))
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(tick / 1_000_000L)));
        // RED without the guard: both raw nanos values were pushed verbatim against millis stats.
        assertThat(fp.toString(), not(containsString(String.valueOf(tick))));
        assertThat(fp.toString(), not(containsString(String.valueOf(nonTick))));
    }

    /**
     * A physical {@code TIME(MICROS)} column reads as {@code date_nanos} holding a nanosecond-of-day, while the
     * footer statistics hold the raw microseconds — so the bound must be scaled down by 1_000 before it is pushed,
     * exactly as for a {@code TIMESTAMP(MICROS)} column. Pushing the nanosecond literal verbatim would prune row
     * groups the query matches, so the test asserts the scaled value is there and the unscaled one is not.
     */
    public void testDateNanosOverTimeColumnPushesTheScaledBound() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("t")
            .named("test");
        long nanosOfDay = 43_200_000_000_000L; // 12:00:00
        long microsOfDay = nanosOfDay / 1_000L;

        Expression cmp = new GreaterThan(Source.EMPTY, attr("t", DataType.DATE_NANOS), lit(nanosOfDay, DataType.DATE_NANOS), null);
        FilterPredicate fp = new ParquetPushedExpressions(List.of(cmp)).toFilterPredicate(schema);
        assertNotNull("date_nanos over TIME(MICROS) is a plain unit scale and must push", fp);
        assertThat(fp.toString(), containsString(String.valueOf(microsOfDay)));
        assertThat("the nanosecond literal never reaches the footer", fp.toString(), not(containsString(String.valueOf(nanosOfDay))));

        Expression inExpr = new In(Source.EMPTY, attr("t", DataType.DATE_NANOS), List.of(lit(nanosOfDay, DataType.DATE_NANOS)));
        FilterPredicate inFp = new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema);
        assertNotNull("date_nanos IN over TIME(MICROS) must push", inFp);
        assertThat(inFp.toString(), containsString(String.valueOf(microsOfDay)));
    }

    /**
     * An {@code INT32} {@code TIME(MILLIS)} column reads as {@code date}, and its stored millisecond of day IS the
     * epoch-millis value a literal carries, so the bound pushes unscaled against the physical {@code intColumn}.
     * This column pushed through the LONG arm before it became temporal; the assertion that the day scale is NOT
     * applied is what separates the new arm from the {@code DATE} arm beside it.
     */
    public void testDatetimeOverInt32TimeMillisColumnPushesUnscaled() {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .as(timeType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("t")
            .named("test");
        int millisOfDay = 37_230_000; // 10:20:30

        Expression cmp = new GreaterThan(Source.EMPTY, attr("t", DataType.DATETIME), datetimeLit(millisOfDay), null);
        FilterPredicate fp = new ParquetPushedExpressions(List.of(cmp)).toFilterPredicate(schema);
        assertNotNull("a millisecond of day is already the epoch-millis value and must push", fp);
        assertThat(fp.toString(), containsString(String.valueOf(millisOfDay)));
        // Under the DATE arm's day scale the bound would floor to 0, which prunes nothing and reads as a pass.
        assertThat("the day scale belongs to DATE, not TIME", fp.toString(), not(containsString("(t, 0)")));
    }

    /**
     * The same column under {@code IN}, which is a separate translator and was missed when the comparison arm was
     * added. Before TIME became temporal this set pushed through {@code translateLongIn}'s {@code INT32} arm, so a
     * decline here is a pruning regression against main rather than a pre-existing gap.
     * {@code integralDecodeScalesRelativeToRawStats} returns {@code false} for {@code TIME(MILLIS)}, which is what
     * let the LONG path push it, and that method is unchanged.
     */
    public void testDatetimeInOverInt32TimeMillisColumnPushesUnscaled() {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .as(timeType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("t")
            .named("test");
        int morning = 37_230_000; // 10:20:30
        int evening = 73_830_000; // 20:30:30

        Expression in = new In(Source.EMPTY, attr("t", DataType.DATETIME), List.of(datetimeLit(morning), datetimeLit(evening)));
        FilterPredicate fp = new ParquetPushedExpressions(List.of(in)).toFilterPredicate(schema);
        assertNotNull("an IN over a millisecond-of-day column must push, as it did before TIME became temporal", fp);
        assertThat(fp.toString(), containsString(String.valueOf(morning)));
        assertThat(fp.toString(), containsString(String.valueOf(evening)));
    }

    /**
     * A literal outside {@code int} range is dropped from the pushed set rather than declining the whole predicate.
     * The remaining set is an exact subset, which is what keeps it correct when the {@code IN} is wrapped in
     * {@code NOT} -- the {@code DATE} arm beside it can only drop whole literals for the same reason.
     */
    public void testDatetimeInOverInt32TimeMillisDropsOutOfRangeLiteral() {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .as(timeType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("t")
            .named("test");
        int morning = 37_230_000;

        Expression in = new In(
            Source.EMPTY,
            attr("t", DataType.DATETIME),
            List.of(datetimeLit(morning), datetimeLit(Integer.MAX_VALUE + 1L))
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(in)).toFilterPredicate(schema);
        assertNotNull("the in-range literal still pushes", fp);
        assertThat(fp.toString(), containsString(String.valueOf(morning)));
    }

    /**
     * {@code TIME(NANOS)} is the identity: the file's unit is the block's, so the bound pushes unchanged. Pinned
     * beside the {@code MICROS} case so a fix that scales every TIME unit by 1_000 fails here.
     */
    public void testDateNanosOverTimeNanosColumnPushesUnscaled() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("t")
            .named("test");
        long nanosOfDay = 43_200_000_000_123L;

        Expression cmp = new GreaterThan(Source.EMPTY, attr("t", DataType.DATE_NANOS), lit(nanosOfDay, DataType.DATE_NANOS), null);
        FilterPredicate fp = new ParquetPushedExpressions(List.of(cmp)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(nanosOfDay)));
    }

    /**
     * The complement of the decline below: a declared {@code long} over a {@code TIME(NANOS)} column pushes the
     * literal unchanged, because {@code castBlock(DATE_NANOS -> LONG)} is the identity and the footer already holds
     * that same nanosecond-of-day. Pinned so that widening the decline to every {@code TIME} unit loses pruning
     * loudly rather than silently.
     */
    public void testDeclaredLongOverTimeNanosColumnPushes() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timeType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("t")
            .named("test");
        long nanosOfDay = 43_200_000_000_123L;

        Expression cmp = new GreaterThan(Source.EMPTY, attr("t", DataType.LONG), lit(nanosOfDay, DataType.LONG), null);
        FilterPredicate fp = new ParquetPushedExpressions(List.of(cmp)).toFilterPredicate(schema);
        assertNotNull("a long bound over TIME(NANOS) is the identity and must push", fp);
        assertThat(fp.toString(), containsString(String.valueOf(nanosOfDay)));
    }

    /**
     * A {@code TIME(MICROS)} column DECLARED as an integral type is the case that must still decline: the decode
     * then hands back the nanosecond-of-day as a plain number while the footer holds microseconds, and an integral
     * predicate carries no unit to reconcile them. {@code integralDecodeScalesRelativeToRawStats} owns that decline
     * and is the reason the inventory keeps its TIME arm.
     */
    public void testDeclaredLongOverTimeMicrosColumnDeclinesPushdown() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("t")
            .named("test");

        Expression cmp = new GreaterThan(Source.EMPTY, attr("t", DataType.LONG), lit(43_200_000_000_000L, DataType.LONG), null);
        assertNull("a long bound over TIME(MICROS) must not push", new ParquetPushedExpressions(List.of(cmp)).toFilterPredicate(schema));
    }

    /**
     * An un-annotated signed INT64 declared {@code date_nanos} holds epoch millis (the unit rule), so a nanos literal
     * pushes as its raw millis value; a literal that is not a whole millisecond matches no stored value and pushes
     * nothing. An unsigned INT64 ({@code intType(64, false)}) decodes sign-wrapped and must decline.
     */
    public void testDeclaredDateNanosOverPlainInt64PushesScaledMillisAndUnsignedDeclines() {
        long millis = 1_719_828_000_123L;
        long nanos = millis * 1_000_000L;
        MessageType plain = Types.buildMessage().required(INT64).named("n").named("test");
        FilterPredicate fp = new ParquetPushedExpressions(List.of(eq("n", DataType.DATE_NANOS, nanos))).toFilterPredicate(plain);
        assertNotNull("un-annotated signed INT64 is the scaled epoch-millis case and must push", fp);
        assertThat(fp.toString(), containsString("eq(n, " + millis + ")"));
        assertThat("the nanos literal never reaches the footer", fp.toString(), not(containsString(String.valueOf(nanos))));
        assertNull(
            "a sub-millisecond literal has no stored counterpart",
            new ParquetPushedExpressions(List.of(eq("n", DataType.DATE_NANOS, nanos + 1))).toFilterPredicate(plain)
        );

        MessageType unsigned = Types.buildMessage().required(INT64).as(LogicalTypeAnnotation.intType(64, false)).named("n").named("test");
        assertNull(
            "date_nanos over unsigned INT64 must not push",
            new ParquetPushedExpressions(List.of(eq("n", DataType.DATE_NANOS, nanos))).toFilterPredicate(unsigned)
        );
    }

    /**
     * A bare INT64 declared {@code date_nanos} and the same column declared {@code {date_nanos, format: epoch_millis}}
     * decode identically, so their raw-to-decoded relations must be identical too — {@code ScaleUp(1e6)} — or the
     * pushdown and TopN rails would prune against a different unit than the scan produces. Under {@code date} the bare
     * column stays the identity.
     */
    public void testBareInt64DateNanosRelationEqualsEpochMillisFormat() {
        PrimitiveType bare = Types.required(INT64).named("ts");
        DeclaredTypeCoercions.RawDecodeRelation noFormat = ParquetColumnDecoding.rawDecodeRelation(bare, DataType.DATE_NANOS, null);
        assertEquals(new DeclaredTypeCoercions.RawDecodeRelation.ScaleUp(1_000_000L), noFormat);
        assertEquals(ParquetColumnDecoding.rawDecodeRelation(bare, DataType.DATE_NANOS, "epoch_millis"), noFormat);
        assertEquals(
            new DeclaredTypeCoercions.RawDecodeRelation.Identity(),
            ParquetColumnDecoding.rawDecodeRelation(bare, DataType.DATETIME, null)
        );
    }

    // --- Folded temporal IN: date_nanos and datetime share temporalInPredicate, which DROPS (not declines on)
    // elements that decode to nothing under a ScaleUp/Identity map, so the tick elements still prune. ---

    /**
     * A {@code date_nanos} column declared {@code epoch_second} over a bare INT64 scales the scan x1e9 (one stored
     * second decodes to 1e9 nanos), so only a whole-second literal has a raw counterpart. An IN mixing a whole-second
     * tick with a sub-second non-tick must still push the tick's raw band and DROP the non-tick — never decline the
     * whole push (which would forfeit the pruning the tick element earns).
     */
    public void testDateNanosInEpochSecondDropsNonTickPushesTick() {
        MessageType schema = Types.buildMessage().required(INT64).named("ts").named("test");
        long tickNanos = 1_700_000_000_000_000_000L;    // exactly 1_700_000_000 s -> raw 1_700_000_000
        long nonTickNanos = 1_700_000_000_500_000_000L; // 0.5 s past a second boundary -> no stored second equals it
        Expression inExpr = new In(
            Source.EMPTY,
            attr("ts", DataType.DATE_NANOS),
            List.of(lit(tickNanos, DataType.DATE_NANOS), lit(nonTickNanos, DataType.DATE_NANOS))
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema, Map.of("ts", "epoch_second"));
        assertNotNull("the whole-second tick must still push even though the non-tick element drops", fp);
        assertThat("the tick pushes its raw seconds value", fp.toString(), containsString("1700000000"));
        assertThat("the raw nanos literal never reaches the footer", fp.toString(), not(containsString(String.valueOf(tickNanos))));
        assertThat("the sub-second non-tick is dropped", fp.toString(), not(containsString(String.valueOf(nonTickNanos))));
    }

    /**
     * A bare INT64 declared {@code date_nanos} holds epoch millis, scaled x1e6 by the scan, so every whole-millisecond
     * element of an IN pushes its raw millis value and a sub-millisecond element — which no stored value can equal —
     * drops without declining the rest.
     */
    public void testDateNanosInBareInt64PushesMillisTicksDropsNonTicks() {
        MessageType schema = Types.buildMessage().required(INT64).named("ts").named("test");
        long a = 1_719_828_000_123L;
        long b = 1_719_828_000_987L;
        long nonTick = b * 1_000_000L + 654_321L;
        Expression inExpr = new In(
            Source.EMPTY,
            attr("ts", DataType.DATE_NANOS),
            List.of(lit(a * 1_000_000L, DataType.DATE_NANOS), lit(b * 1_000_000L, DataType.DATE_NANOS), lit(nonTick, DataType.DATE_NANOS))
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("eq(ts, " + a + ")"));
        assertThat(fp.toString(), containsString("eq(ts, " + b + ")"));
        assertThat("the sub-millisecond element is dropped", fp.toString(), not(containsString(String.valueOf(nonTick))));
    }

    /**
     * The same folded behavior on the {@code DATETIME} arm: a column declared {@code epoch_second} scales the scan
     * x1000, so a sub-second-millis literal has no raw counterpart. Before the fold {@code temporalInPredicate}
     * DECLINED the whole push if any element's band was null; now it DROPS the non-tick and keeps pushing the tick.
     */
    public void testDatetimeInEpochSecondDropsNonTickPushesTick() {
        MessageType schema = Types.buildMessage().required(INT64).named("ts").named("test");
        long tickMillis = 7000L;    // exactly 7 s -> raw 7
        long nonTickMillis = 7500L; // 7.5 s -> no stored second equals it
        Expression inExpr = new In(
            Source.EMPTY,
            attr("ts", DataType.DATETIME),
            List.of(datetimeLit(tickMillis), datetimeLit(nonTickMillis))
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema, Map.of("ts", "epoch_second"));
        assertNotNull("the whole-second tick must still push even though the non-tick element drops", fp);
        assertThat(fp.toString(), containsString("eq(ts, 7)"));
        assertThat("the sub-second non-tick is dropped", fp.toString(), not(containsString("eq(ts, 7500)")));
    }

    // --- DATE (INT32) ---

    public void testToFilterPredicateDateInt32() {
        MessageType schema = Types.buildMessage().required(INT32).as(dateType()).named("d").named("test");

        long millis = 86400000L * 19723; // some date
        int expectedDays = (int) (millis / ParquetPushedExpressions.MILLIS_PER_DAY);
        Expression expr = eq("d", DataType.DATETIME, millis);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(expectedDays)));
    }

    /**
     * A DATE column stores whole days; {@code d < <non-midnight millis>} must round the day bound UP (ceilDiv), not
     * down. With floorDiv the predicate becomes {@code day < floor(millis)} and prunes the row group holding the very
     * day the literal falls in — silent data loss. Reachable with a plain inferred date column, no declared schema.
     */
    public void testDateColumnLessThanNonMidnightRoundsBoundUp() {
        MessageType schema = Types.buildMessage().required(INT32).as(dateType()).named("d").named("test");

        long day = 19723L;
        long nonMidnight = day * ParquetPushedExpressions.MILLIS_PER_DAY + 1; // 1ms past midnight of day 19723
        Expression lt = new LessThan(Source.EMPTY, attr("d", DataType.DATETIME), datetimeLit(nonMidnight), null);

        FilterPredicate fp = new ParquetPushedExpressions(List.of(lt)).toFilterPredicate(schema);
        assertNotNull(fp);
        // ceilDiv(nonMidnight) == day + 1, so lt keeps day 19723; floorDiv would push lt(day 19723) and prune it.
        assertThat(fp.toString(), containsString(String.valueOf(day + 1)));
    }

    /**
     * {@code d != <non-midnight millis>} is true for every day (no day equals a non-midnight instant), so pushing a
     * {@code notEq(day)} — which parquet-mr uses to prune an all-that-day row group — would drop matching rows. A
     * non-midnight {@code !=} must decline pushdown (only a midnight literal is exactly representable).
     */
    public void testDateColumnNotEqualsNonMidnightDeclinesPushdown() {
        MessageType schema = Types.buildMessage().required(INT32).as(dateType()).named("d").named("test");

        long nonMidnight = 19723L * ParquetPushedExpressions.MILLIS_PER_DAY + 1;
        Expression ne = new NotEquals(Source.EMPTY, attr("d", DataType.DATETIME), datetimeLit(nonMidnight), null);

        assertNull(
            "d != <non-midnight> must not push a notEq day predicate",
            new ParquetPushedExpressions(List.of(ne)).toFilterPredicate(schema)
        );
    }

    /** {@code d <= <non-midnight>} rounds DOWN (floorDiv) — that direction is correct, so it must still push. */
    public void testDateColumnLessThanOrEqualNonMidnightStillPushes() {
        MessageType schema = Types.buildMessage().required(INT32).as(dateType()).named("d").named("test");

        long day = 19723L;
        long nonMidnight = day * ParquetPushedExpressions.MILLIS_PER_DAY + 1;
        Expression lte = new LessThanOrEqual(Source.EMPTY, attr("d", DataType.DATETIME), datetimeLit(nonMidnight), null);

        FilterPredicate fp = new ParquetPushedExpressions(List.of(lte)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(day))); // floorDiv == day 19723, correct for <=
    }

    /** {@code d == <non-midnight>} matches no day, so it must decline (only a midnight literal is exactly representable). */
    public void testDateColumnEqualsNonMidnightDeclinesPushdown() {
        MessageType schema = Types.buildMessage().required(INT32).as(dateType()).named("d").named("test");

        long nonMidnight = 19723L * ParquetPushedExpressions.MILLIS_PER_DAY + 1;
        assertNull(
            "d == <non-midnight> must not push an eq day predicate",
            new ParquetPushedExpressions(List.of(eq("d", DataType.DATETIME, nonMidnight))).toFilterPredicate(schema)
        );
    }

    /** {@code d > <non-midnight>} rounds DOWN (floorDiv) — the correct direction for {@code >} — so it still pushes. */
    public void testDateColumnGreaterThanNonMidnightStillPushes() {
        MessageType schema = Types.buildMessage().required(INT32).as(dateType()).named("d").named("test");

        long day = 19723L;
        long nonMidnight = day * ParquetPushedExpressions.MILLIS_PER_DAY + 1;
        Expression gt = new GreaterThan(Source.EMPTY, attr("d", DataType.DATETIME), datetimeLit(nonMidnight), null);

        FilterPredicate fp = new ParquetPushedExpressions(List.of(gt)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(day))); // floorDiv == day 19723, correct for >
    }

    /** {@code d >= <non-midnight>} rounds UP (ceilDiv), which only over-includes the boundary day — safe, still pushes. */
    public void testDateColumnGreaterThanOrEqualNonMidnightStillPushes() {
        MessageType schema = Types.buildMessage().required(INT32).as(dateType()).named("d").named("test");

        long day = 19723L;
        long nonMidnight = day * ParquetPushedExpressions.MILLIS_PER_DAY + 1;
        Expression gte = new GreaterThanOrEqual(Source.EMPTY, attr("d", DataType.DATETIME), datetimeLit(nonMidnight), null);

        FilterPredicate fp = new ParquetPushedExpressions(List.of(gte)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(day + 1))); // ceilDiv == day 19724
    }

    /** {@code d == <midnight>} is exactly representable and must still push the eq day predicate. */
    public void testDateColumnEqualsMidnightStillPushes() {
        MessageType schema = Types.buildMessage().required(INT32).as(dateType()).named("d").named("test");

        long day = 19723L;
        long midnight = day * ParquetPushedExpressions.MILLIS_PER_DAY;
        FilterPredicate fp = new ParquetPushedExpressions(List.of(eq("d", DataType.DATETIME, midnight))).toFilterPredicate(schema);
        assertNotNull("d == <midnight> is exact and must still push", fp);
        assertThat(fp.toString(), containsString(String.valueOf(day)));
    }

    /** {@code d IN (midnight, non-midnight)} keeps only the midnight day; the non-midnight literal can equal no day. */
    public void testDateColumnInDropsNonMidnightElement() {
        MessageType schema = Types.buildMessage().required(INT32).as(dateType()).named("d").named("test");

        long midnightDay = 19723L;
        long midnight = midnightDay * ParquetPushedExpressions.MILLIS_PER_DAY;
        long nonMidnight = 20000L * ParquetPushedExpressions.MILLIS_PER_DAY + 5;
        Expression in = new In(Source.EMPTY, attr("d", DataType.DATETIME), List.of(datetimeLit(midnight), datetimeLit(nonMidnight)));

        FilterPredicate fp = new ParquetPushedExpressions(List.of(in)).toFilterPredicate(schema);
        assertNotNull(fp);
        String repr = fp.toString();
        assertThat("the midnight day is pushed", repr, containsString(String.valueOf(midnightDay)));
        assertThat("the non-midnight day must be dropped, not floorDiv'd in", repr, not(containsString(String.valueOf(20000L))));
    }

    // --- Declared LONG over an UNSIGNED_64 column (signed/unsigned comparator mismatch) ---

    /**
     * A {@code uint64} column DECLARED as {@code long} decodes via signed sign-wrap (raws >= 2^63 read as negative),
     * so signed-block ordering disagrees with parquet-mr's UNSIGNED row-group comparator for EVERY ordered op and
     * either literal sign. {@code u < 100} would prune the negative-block groups (large unsigned) that genuinely match
     * (a false negative RECHECK cannot undo); {@code u > 5}, though over-including on its own, mis-prunes once wrapped
     * in {@code NOT}. So every ordered comparison must decline, whatever the literal sign.
     */
    public void testDeclaredLongOverUnsignedInt64OrderedDeclinesPushdown() {
        MessageType schema = Types.buildMessage().required(INT64).as(LogicalTypeAnnotation.intType(64, false)).named("u").named("test");

        for (long literal : new long[] { -5L, 100L }) {
            Expression gt = new GreaterThan(Source.EMPTY, attr("u", DataType.LONG), lit(literal, DataType.LONG), null);
            assertNull(
                "u > " + literal + " over uint64 must not push",
                new ParquetPushedExpressions(List.of(gt)).toFilterPredicate(schema)
            );

            Expression lt = new LessThan(Source.EMPTY, attr("u", DataType.LONG), lit(literal, DataType.LONG), null);
            assertNull(
                "u < " + literal + " over uint64 must not push",
                new ParquetPushedExpressions(List.of(lt)).toFilterPredicate(schema)
            );

            Expression lte = new LessThanOrEqual(Source.EMPTY, attr("u", DataType.LONG), lit(literal, DataType.LONG), null);
            assertNull(
                "u <= " + literal + " over uint64 must not push",
                new ParquetPushedExpressions(List.of(lte)).toFilterPredicate(schema)
            );
        }
    }

    /** {@code eq}/{@code notEq} are bit-pattern exact regardless of sign, so an equality literal over uint64 still pushes. */
    public void testDeclaredLongOverUnsignedInt64EqStillPushes() {
        MessageType schema = Types.buildMessage().required(INT64).as(LogicalTypeAnnotation.intType(64, false)).named("u").named("test");

        assertNotNull(
            "u == -5 over uint64 is bit-exact and must still push",
            new ParquetPushedExpressions(List.of(eq("u", DataType.LONG, -5L))).toFilterPredicate(schema)
        );
        assertNotNull(
            "u == 5 over uint64 is bit-exact and must still push",
            new ParquetPushedExpressions(List.of(eq("u", DataType.LONG, 5L))).toFilterPredicate(schema)
        );
    }

    /** A plain (signed) INT64 still pushes ordered comparisons — the decline is scoped to the unsigned annotation. */
    public void testDeclaredLongOverSignedInt64OrderedStillPushes() {
        MessageType schema = Types.buildMessage().required(INT64).named("n").named("test");

        Expression lt = new LessThan(Source.EMPTY, attr("n", DataType.LONG), lit(100L, DataType.LONG), null);
        FilterPredicate fp = new ParquetPushedExpressions(List.of(lt)).toFilterPredicate(schema);
        assertNotNull("a plain signed INT64 must still push ordered comparisons", fp);
        assertThat(fp.toString(), containsString("100"));
    }

    // --- Genuine ESQL UNSIGNED_LONG column ---

    /**
     * Over a genuine {@code UINT_64}-annotated physical column, every comparison — ordered included — pushes: the
     * sign-flip-encoded literal is un-flipped back to the file's raw bits (the encode is its own inverse), and
     * parquet-mr applies its native UNSIGNED comparator to those bits, which agrees with ESQL's true-unsigned
     * ordering.
     */
    public void testUnsignedLongOverUint64PushesOrderedAndUnflipsLiteral() {
        MessageType schema = uint64Schema();

        // raw == 5: a "large" unsigned magnitude (2^63 + 5) whose sign-flip-encoded literal is negative.
        long encodedLiteral = ParquetColumnDecoding.encodeUnsignedLong(5L);
        Expression gt = new GreaterThan(
            Source.EMPTY,
            attr("u64", DataType.UNSIGNED_LONG),
            lit(encodedLiteral, DataType.UNSIGNED_LONG),
            null
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(gt)).toFilterPredicate(schema);
        assertNotNull("ordered comparison over a genuine uint64 column must push", fp);
        assertThat(
            "the pushed predicate must carry the raw (un-flipped) bits, not the encoded literal",
            fp.toString(),
            containsString("gt(u64, 5)")
        );
    }

    public void testUnsignedLongOverUint64EqPushes() {
        MessageType schema = uint64Schema();
        long encodedLiteral = ParquetColumnDecoding.encodeUnsignedLong(5L);
        Expression expr = eq("u64", DataType.UNSIGNED_LONG, encodedLiteral);
        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("eq(u64, 5)"));
    }

    /**
     * A column DECLARED {@code unsigned_long} over a plain (non-annotated) physical {@code INT64} decodes its
     * blocks sign-flip-encoded regardless of the missing annotation, but the file's own footer stats were computed
     * under a SIGNED comparator — disagreeing with ESQL's unsigned ordering for any row group spanning both
     * bit-pattern halves. Every ordered comparison must decline; eq/notEq are bit-exact
     * membership tests and remain safe.
     */
    public void testUnsignedLongOverPlainInt64OrderedDeclinesButEqStillPushes() {
        MessageType schema = Types.buildMessage().required(INT64).named("u").named("test");
        long encodedLiteral = ParquetColumnDecoding.encodeUnsignedLong(100L);

        Expression gt = new GreaterThan(Source.EMPTY, attr("u", DataType.UNSIGNED_LONG), lit(encodedLiteral, DataType.UNSIGNED_LONG), null);
        assertNull(
            "ordered comparison over a plain (non-annotated) INT64 must decline",
            new ParquetPushedExpressions(List.of(gt)).toFilterPredicate(schema)
        );

        Expression eqExpr = eq("u", DataType.UNSIGNED_LONG, encodedLiteral);
        FilterPredicate fp = new ParquetPushedExpressions(List.of(eqExpr)).toFilterPredicate(schema);
        assertNotNull("eq is bit-exact and must still push", fp);
        assertThat(fp.toString(), containsString("eq(u, 100)"));
    }

    /**
     * parquet-mr's IN pruning reduces the pushed set to one combined min/max pair using natural (signed) ordering;
     * over a genuine uint64 column (row-group stats compared with the UNSIGNED comparator instead) that reduction
     * corrupts the range whenever the raw bits straddle both sign halves.
     */
    public void testUnsignedLongInMixedSignOverUint64IsNotPushed() {
        MessageType schema = uint64Schema();
        Expression inExpr = new In(
            Source.EMPTY,
            attr("u64", DataType.UNSIGNED_LONG),
            List.of(
                lit(ParquetColumnDecoding.encodeUnsignedLong(100_000L), DataType.UNSIGNED_LONG),
                lit(ParquetColumnDecoding.encodeUnsignedLong(-1L), DataType.UNSIGNED_LONG)
            )
        );
        assertNull(
            "a raw-bit sign-mixed IN set against a genuine uint64 column must not be pushed",
            new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema)
        );
    }

    public void testUnsignedLongInAllSameSignOverUint64StillPushes() {
        MessageType schema = uint64Schema();
        Expression inExpr = new In(
            Source.EMPTY,
            attr("u64", DataType.UNSIGNED_LONG),
            List.of(
                lit(ParquetColumnDecoding.encodeUnsignedLong(-1L), DataType.UNSIGNED_LONG),
                lit(ParquetColumnDecoding.encodeUnsignedLong(-2L), DataType.UNSIGNED_LONG)
            )
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("in(u64"));
    }

    /**
     * Over a plain (non-annotated) physical column, the row-group stats and parquet-mr's internal query-set
     * summary both use the same (signed) comparator, so there is no combined-range corruption to guard against —
     * a raw-bit sign mix still pushes.
     */
    public void testUnsignedLongInOverPlainInt64AlwaysPushes() {
        MessageType schema = Types.buildMessage().required(INT64).named("u").named("test");
        Expression inExpr = new In(
            Source.EMPTY,
            attr("u", DataType.UNSIGNED_LONG),
            List.of(
                lit(ParquetColumnDecoding.encodeUnsignedLong(100_000L), DataType.UNSIGNED_LONG),
                lit(ParquetColumnDecoding.encodeUnsignedLong(-1L), DataType.UNSIGNED_LONG)
            )
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema);
        assertNotNull("a sign-mixed IN set over a plain INT64 column has no combined-range hazard and must push", fp);
        assertThat(fp.toString(), containsString("in(u"));
    }

    // --- INT96 (skip pushdown) ---

    public void testToFilterPredicateInt96SkipsPushdown() {
        MessageType schema = Types.buildMessage().required(INT96).named("ts").named("test");

        Expression expr = eq("ts", DataType.DATETIME, 1700000000000L);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNull(fp);
    }

    // --- Column not in schema ---

    public void testToFilterPredicateColumnNotInSchema() {
        MessageType schema = Types.buildMessage().required(INT32).named("id").named("test");

        Expression expr = eq("missing_col", DataType.DATETIME, 1700000000000L);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNull(fp);
    }

    // --- Declared-retype physical-type guard (F-PUSH-KW) ---

    /**
     * A declared retype ({@code keyword}/{@code integer}/{@code boolean} over a physical {@code
     * INT64}) is a supported coercion, so the predicate reaches the INTEGER/KEYWORD/BOOLEAN arms.
     * Without the physical-type guard those arms mint a BINARY/INT32/BOOLEAN predicate against an
     * INT64 column — a declared-type mismatch parquet-mr rejects or mis-prunes. They must decline
     * (the conjunct stays RECHECK, {@code FilterExec} re-applies the real semantics).
     */
    public void testDeclaredRetypeOverInt64DeclinesPushdown() {
        MessageType schema = Types.buildMessage().required(INT64).named("code").named("test");

        assertNull(
            "keyword over int64 declines",
            new ParquetPushedExpressions(List.of(eq("code", DataType.KEYWORD, new BytesRef("42")))).toFilterPredicate(schema)
        );
        assertNull(
            "integer over int64 declines",
            new ParquetPushedExpressions(List.of(eq("code", DataType.INTEGER, 42))).toFilterPredicate(schema)
        );
        assertNull(
            "boolean over int64 declines",
            new ParquetPushedExpressions(List.of(eq("code", DataType.BOOLEAN, true))).toFilterPredicate(schema)
        );
        assertNull(
            "keyword IN over int64 declines",
            new ParquetPushedExpressions(
                List.of(new In(Source.EMPTY, attr("code", DataType.KEYWORD), List.of(lit(new BytesRef("42"), DataType.KEYWORD))))
            ).toFilterPredicate(schema)
        );
        assertNull(
            "STARTS_WITH over int64 declines",
            new ParquetPushedExpressions(
                List.of(new StartsWith(Source.EMPTY, attr("code", DataType.KEYWORD), lit(new BytesRef("4"), DataType.KEYWORD)))
            ).toFilterPredicate(schema)
        );
    }

    /**
     * Positive control for the guard: a genuine keyword/boolean column (physical BINARY/BOOLEAN)
     * still pushes — the guard passes on a matching physical, so no pushdown is lost.
     */
    public void testGenuineKeywordAndBooleanStillPush() {
        MessageType kwSchema = Types.buildMessage()
            .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("s")
            .named("test");
        assertNotNull(
            "keyword over BINARY still pushes",
            new ParquetPushedExpressions(List.of(eq("s", DataType.KEYWORD, new BytesRef("x")))).toFilterPredicate(kwSchema)
        );

        MessageType boolSchema = Types.buildMessage()
            .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BOOLEAN)
            .named("b")
            .named("test");
        assertNotNull(
            "boolean over BOOLEAN still pushes",
            new ParquetPushedExpressions(List.of(eq("b", DataType.BOOLEAN, true))).toFilterPredicate(boolSchema)
        );
    }

    // --- Mixed types (DATETIME + INTEGER) ---

    public void testToFilterPredicateMixedTypes() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ts")
            .required(INT32)
            .named("id")
            .named("test");

        Expression tsExpr = new GreaterThan(Source.EMPTY, attr("ts", DataType.DATETIME), datetimeLit(1000L), null);
        Expression idExpr = eq("id", DataType.INTEGER, 42);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(tsExpr, idExpr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        String repr = fp.toString();
        assertThat(repr, containsString("ts"));
        assertThat(repr, containsString("id"));
    }

    // --- Range on DATE schema ---

    public void testToFilterPredicateRangeOnDate() {
        MessageType schema = Types.buildMessage().required(INT32).as(dateType()).named("d").named("test");

        long lowerMillis = 86400000L * 100;
        long upperMillis = 86400000L * 200;
        int expectedLowerDays = 100;
        int expectedUpperDays = 200;

        Expression range = new Range(
            Source.EMPTY,
            attr("d", DataType.DATETIME),
            datetimeLit(lowerMillis),
            true,
            datetimeLit(upperMillis),
            true,
            ZoneOffset.UTC
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(range));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        String repr = fp.toString();
        assertThat(repr, containsString(String.valueOf(expectedLowerDays)));
        assertThat(repr, containsString(String.valueOf(expectedUpperDays)));
    }

    // --- IN list on TIMESTAMP_MICROS ---

    public void testToFilterPredicateInListOnTimestampMicros() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test");

        long millis1 = 1000L;
        long millis2 = 2000L;

        Expression inExpr = new In(Source.EMPTY, attr("ts", DataType.DATETIME), List.of(datetimeLit(millis1), datetimeLit(millis2)));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(inExpr));

        // A declared `date` over MICROS decodes by truncating division, so each element covers a BAND of 1000 raw
        // micros, not a point. IN pushes the OR of those bands: every micro that decodes to 1000ms OR 2000ms, and
        // nothing that decodes to neither. Pushing the band FLOORS as a point IN (what this used to assert) would
        // silently prune every matching row above each floor.
        String repr = pushed.toFilterPredicate(schema).toString();
        assertThat(repr, containsString("gteq(ts, 1000000)"));
        assertThat(repr, containsString("lteq(ts, 1000999)"));
        assertThat(repr, containsString("gteq(ts, 2000000)"));
        assertThat(repr, containsString("lteq(ts, 2000999)"));
    }

    // --- Overflow protection ---

    public void testToFilterPredicateOverflowProtection() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("ts")
            .named("test");

        // A millis value that would overflow when multiplied by 1_000_000
        long hugeMillis = Long.MAX_VALUE / 1000;
        Expression expr = eq("ts", DataType.DATETIME, hugeMillis);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        // Should gracefully skip (return null) instead of throwing
        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNull(fp);
    }

    // --- Non-DATETIME types pass through unchanged ---

    public void testToFilterPredicateIntegerPassthrough() {
        MessageType schema = Types.buildMessage().required(INT32).named("id").named("test");

        Expression expr = eq("id", DataType.INTEGER, 42);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("42"));
    }

    public void testToFilterPredicateDateLiteralOnDateNanosColumnConverts() {
        MessageType schema = int64Ts(timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS));
        long millis = 1_700_000_000_000L;
        Expression expr = PushdownLiteralConversion.rewrite(
            new Equals(Source.EMPTY, attr("ts", DataType.DATE_NANOS), datetimeLit(millis), null)
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(millis * 1_000_000L)));
    }

    public void testToFilterPredicateDateRangeOnDateNanosColumnConverts() {
        MessageType schema = int64Ts(timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS));
        Expression expr = PushdownLiteralConversion.rewrite(
            new Range(Source.EMPTY, attr("ts", DataType.DATE_NANOS), datetimeLit(1_000L), true, datetimeLit(2_000L), true, ZoneOffset.UTC)
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(1_000L * 1_000_000L)));
        assertThat(fp.toString(), containsString(String.valueOf(2_000L * 1_000_000L)));
    }

    public void testToFilterPredicateDateNanosLiteralOnDateColumnConverts() {
        MessageType schema = int64Ts(timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS));
        long nanos = 1_700_000_000_000_000_000L;
        Expression expr = PushdownLiteralConversion.rewrite(
            new Equals(Source.EMPTY, attr("ts", DataType.DATETIME), lit(nanos, DataType.DATE_NANOS), null)
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(nanos / 1_000_000L)));
        assertThat(fp.toString(), not(containsString(String.valueOf(nanos))));
    }

    public void testToFilterPredicateMatchingDateNanosOnMicrosStillScales() {
        MessageType schema = int64Ts(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS));
        long nanos = 1_700_000_000_123_456_000L;
        FilterPredicate fp = new ParquetPushedExpressions(List.of(eq("ts", DataType.DATE_NANOS, nanos))).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(nanos / 1_000)));
        assertThat(fp.toString(), not(containsString(String.valueOf(nanos))));
    }

    public void testToFilterPredicateIntegerLessThanDoubleWidensToLte() {
        MessageType schema = Types.buildMessage().required(INT32).named("id").named("test");
        Expression expr = PushdownLiteralConversion.rewrite(
            new LessThan(Source.EMPTY, attr("id", DataType.INTEGER), lit(5.5, DataType.DOUBLE), null)
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("lteq"));
        assertThat(fp.toString(), containsString("5"));
        assertThat(fp.toString(), not(containsString("5.5")));
    }

    public void testToFilterPredicateIntegerLessThanOrEqualLongIsTautologyNotTruncated() {
        MessageType schema = Types.buildMessage().required(INT32).named("id").named("test");
        Expression expr = PushdownLiteralConversion.rewrite(
            new LessThanOrEqual(Source.EMPTY, attr("id", DataType.INTEGER), lit(3_000_000_000L, DataType.LONG), null)
        );
        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        // Domain tautology: i <= Integer.MAX_VALUE — never the truncated (int) 3000000000.
        assertThat(fp.toString(), containsString(String.valueOf(Integer.MAX_VALUE)));
        assertThat(fp.toString(), not(containsString("3000000000")));
        assertThat(fp.toString(), not(containsString(String.valueOf((int) 3_000_000_000L))));
    }

    public void testToFilterPredicateLessThanOrEqualDatetime() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ts")
            .named("test");

        long millis = 1700000000000L;
        Expression expr = new LessThanOrEqual(Source.EMPTY, attr("ts", DataType.DATETIME), datetimeLit(millis), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("lteq"));
    }

    // --- equality AND inequality pushdown, end-to-end through the real entry point ---

    /** WHERE ts == millis over a bare INT64 datetime pushes an eq predicate. */
    public void testDatetimeEqPushesEq() {
        MessageType schema = Types.buildMessage().required(INT64).named("ts").named("test");
        FilterPredicate fp = new ParquetPushedExpressions(List.of(eq("ts", DataType.DATETIME, 1704067200000L))).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("eq(ts, 1704067200000)"));
    }

    /** WHERE ts != millis over a bare INT64 datetime pushes a notEq predicate (restored; main had it, the rewrite lost it). */
    public void testDatetimeNotEqPushesNotEq() {
        MessageType schema = Types.buildMessage().required(INT64).named("ts").named("test");
        Expression ne = new NotEquals(Source.EMPTY, attr("ts", DataType.DATETIME), lit(1704067200000L, DataType.DATETIME), null);
        FilterPredicate fp = new ParquetPushedExpressions(List.of(ne)).toFilterPredicate(schema);
        assertNotNull("!= must push, not decline", fp);
        assertThat(fp.toString(), containsString("noteq(ts, 1704067200000)"));
    }

    /** != over a declared epoch_second column inverts the same raw point eq/notEq share. */
    public void testDatetimeNotEqWithEpochSecondPushesRawNotEq() {
        MessageType schema = Types.buildMessage().required(INT64).named("ts").named("test");
        Expression ne = new NotEquals(Source.EMPTY, attr("ts", DataType.DATETIME), lit(1704067200000L, DataType.DATETIME), null);
        FilterPredicate fp = new ParquetPushedExpressions(List.of(ne)).toFilterPredicate(schema, Map.of("ts", "epoch_second"));
        assertNotNull(fp);
        assertThat("the raw seconds point, not the millis literal", fp.toString(), containsString("noteq(ts, 1704067200)"));
    }

    /** date_nanos != over a bare INT64 pushes notEq too, at the raw epoch-millis point. */
    public void testDateNanosNotEqPushesNotEq() {
        MessageType schema = Types.buildMessage().required(INT64).named("ts").named("test");
        Expression ne = new NotEquals(Source.EMPTY, attr("ts", DataType.DATE_NANOS), lit(1704067200000000000L, DataType.DATE_NANOS), null);
        FilterPredicate fp = new ParquetPushedExpressions(List.of(ne)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("noteq(ts, 1704067200000)"));
    }

    // --- annotated TIMESTAMP(MICROS) declared `date`: a truncating decode, every operator ---
    // Real ClickBench has no annotated timestamps, so these cover the shape end-to-end tests on that data cannot.
    // decode = floorDiv(raw_micros, 1000); one decoded milli is the raw band [b*1000, b*1000+999]. The pushed bound
    // must never be STRICTER than the truth (that would prune matching rows), which each case checks by op.

    private MessageType microsSchema() {
        return Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test");
    }

    private String microsPushed(Expression e) {
        FilterPredicate fp = new ParquetPushedExpressions(List.of(e)).toFilterPredicate(microsSchema());
        return fp == null ? null : fp.toString();
    }

    private static Expression cmp(String kind, long millis) {
        var col = attr("ts", DataType.DATETIME);
        var v = lit(millis, DataType.DATETIME);
        return switch (kind) {
            case "gt" -> new GreaterThan(Source.EMPTY, col, v, null);
            case "gte" -> new GreaterThanOrEqual(Source.EMPTY, col, v, null);
            case "lt" -> new LessThan(Source.EMPTY, col, v, null);
            case "lte" -> new LessThanOrEqual(Source.EMPTY, col, v, null);
            case "eq" -> new Equals(Source.EMPTY, col, v, null);
            case "neq" -> new NotEquals(Source.EMPTY, col, v, null);
            default -> throw new IllegalArgumentException(kind);
        };
    }

    public void testMicrosDateGteRoundsToBandStart() {
        // decoded >= 1000ms <=> raw >= 1_000_000 (exact band start)
        assertThat(microsPushed(cmp("gte", 1000L)), containsString("gteq(ts, 1000000)"));
    }

    public void testMicrosDateLtRoundsToBandStart() {
        // decoded < 1000ms <=> raw < 1_000_000 (exact)
        assertThat(microsPushed(cmp("lt", 1000L)), containsString("lt(ts, 1000000)"));
    }

    public void testMicrosDateGtIsExact() {
        // decoded > 1000ms <=> raw >= 1_001_000 <=> raw > 1_000_999. The EXACT bound, not the loose gt(1_000_000):
        // a loose GT is safe pushed directly but stricter-than-truth once wrapped in NOT.
        String r = microsPushed(cmp("gt", 1000L));
        assertThat(r, containsString("gt(ts, 1000999)"));
    }

    public void testMicrosDateLteCoversTheBandTop() {
        // decoded <= 1000ms <=> raw <= 1_000_999 (the band TOP, not its floor)
        assertThat(microsPushed(cmp("lte", 1000L)), containsString("lteq(ts, 1000999)"));
    }

    public void testMicrosDateEqPushesTheWholeBand() {
        String r = microsPushed(cmp("eq", 1000L));
        assertThat("band floor", r, containsString("gteq(ts, 1000000)"));
        assertThat("band top", r, containsString("lteq(ts, 1000999)"));
    }

    public void testMicrosDateNotEqDeclines() {
        // "not this millisecond" is "not this band of 1000 raw values" — a single notEq cannot express it.
        assertNull(microsPushed(cmp("neq", 1000L)));
    }

    public void testNanosDateEqPushesTheWiderBand() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("ts")
            .named("test");
        // decode = floorDiv(raw_nanos, 1_000_000); one milli is a 1e6-wide raw band.
        String r = new ParquetPushedExpressions(List.of(eq("ts", DataType.DATETIME, 1000L))).toFilterPredicate(schema).toString();
        assertThat(r, containsString("gteq(ts, 1000000000)"));
        assertThat(r, containsString("lteq(ts, 1000999999)"));
    }

    /**
     * A declared format can null a physically-present datetime cell (parse failure), so IS NULL must decline the
     * push — pushing eq(col, null) prunes a group whose physical nullCount is 0 but which holds decode-minted nulls.
     */
    public void testDatetimeIsNullDeclinesWhenDecodeCanNull() {
        MessageType schema = Types.buildMessage().required(INT64).named("ts").named("test");
        Expression isNull = new IsNull(Source.EMPTY, attr("ts", DataType.DATETIME));
        FilterPredicate fp = new ParquetPushedExpressions(List.of(isNull)).toFilterPredicate(schema, Map.of("ts", "yyyyMMdd"));
        assertNull("IS NULL over a decode-can-null datetime column must decline", fp);
    }

    /** A plain inferred datetime (bare INT64, no format) never nulls at decode, so IS NULL keeps pushing. */
    public void testDatetimeIsNullStillPushesWhenDecodeCannotNull() {
        MessageType schema = Types.buildMessage().required(INT64).named("ts").named("test");
        Expression isNull = new IsNull(Source.EMPTY, attr("ts", DataType.DATETIME));
        FilterPredicate fp = new ParquetPushedExpressions(List.of(isNull)).toFilterPredicate(schema);
        assertNotNull("IS NULL over a non-nulling inferred datetime must still push", fp);
    }

    /**
     * The IS NULL pushdown gate must track {@link ParquetColumnDecoding#decodeCanNull} across the WHOLE truth table,
     * not the two cells the pair above pins. A decode that can mint a null from a physically-present value (a rescaling
     * temporal read at its range edge, or a format parse failure) makes the decoded null-set larger than the physical
     * one, so {@code eq(col, null)} would prune a row group whose {@code nullCount == 0}. What declines is narrower
     * than "anything that rescales": a narrowing is total, so only a read that can leave a value with no
     * representation at all declines -- the millis-to-nanos widen of a bare {@code INT64} and any format parse.
     * {@code TIMESTAMP(MICROS)} declines too, but conservatively rather than necessarily: its declared-{@code date}
     * decode is a fused pair now and cannot null, and the arm is keyed on the declared type rather than the file's,
     * which is what a relaxation would have to change first. Mutating {@code decodeCanNull} to
     * {@code declaredFormat != null} reds this.
     */
    public void testIsNullPushdownGateMatchesDecodeCanNullTruthTable() {
        LogicalTypeAnnotation.TimeUnit millis = LogicalTypeAnnotation.TimeUnit.MILLIS;
        LogicalTypeAnnotation.TimeUnit micros = LogicalTypeAnnotation.TimeUnit.MICROS;
        LogicalTypeAnnotation.TimeUnit nanos = LogicalTypeAnnotation.TimeUnit.NANOS;
        record Case(String name, MessageType schema, DataType declared, String format, boolean pushes) {}
        List<Case> cases = List.of(
            // DATETIME: the identity reads over bare / MILLIS push, and so does the NANOS narrowing -- floorDiv is
            // total over the whole long domain. MICROS is the one decline, and a conservative one: see the javadoc.
            new Case("datetime / bare INT64", int64Ts(null), DataType.DATETIME, null, true),
            new Case("datetime / TIMESTAMP(MILLIS)", int64Ts(timestampType(true, millis)), DataType.DATETIME, null, true),
            new Case("datetime / TIMESTAMP(MICROS)", int64Ts(timestampType(true, micros)), DataType.DATETIME, null, false),
            new Case("datetime / TIMESTAMP(NANOS)", int64Ts(timestampType(true, nanos)), DataType.DATETIME, null, true),
            new Case("datetime / bare INT64 + epoch_second", int64Ts(null), DataType.DATETIME, "epoch_second", false),
            // DATE_NANOS: NANOS is the identity and TIME is bounded by the day, so both push; the bare INT64's
            // millis->nanos widen nulls outside 1677..2262, and MICROS/MILLIS scale into the same edge.
            new Case("date_nanos / bare INT64", int64Ts(null), DataType.DATE_NANOS, null, false),
            new Case("date_nanos / TIMESTAMP(MILLIS)", int64Ts(timestampType(true, millis)), DataType.DATE_NANOS, null, false),
            new Case("date_nanos / TIMESTAMP(MICROS)", int64Ts(timestampType(true, micros)), DataType.DATE_NANOS, null, false),
            new Case("date_nanos / TIMESTAMP(NANOS)", int64Ts(timestampType(true, nanos)), DataType.DATE_NANOS, null, true),
            new Case("date_nanos / bare INT64 + epoch_second", int64Ts(null), DataType.DATE_NANOS, "epoch_second", false),
            // A well-formed TIME value is bounded by the day, far inside the scale's edge -- but nothing enforces
            // that a file obeys its own annotation, and the MICROS unit carries the same overflow guard a timestamp
            // does, so a value past the bound nulls and IS NULL has to decline. NANOS has no guard on its path and
            // its decode is the identity, so it pushes.
            new Case("date_nanos / TIME(MICROS)", int64Ts(timeType(true, micros)), DataType.DATE_NANOS, null, false),
            new Case("date_nanos / TIME(NANOS)", int64Ts(timeType(true, nanos)), DataType.DATE_NANOS, null, true),
            new Case("datetime / TIME(MICROS)", int64Ts(timeType(true, micros)), DataType.DATETIME, null, false),
            new Case("datetime / TIME(NANOS)", int64Ts(timeType(true, nanos)), DataType.DATETIME, null, true),
            // INT32 inferred DATE (days -> millis) and TIME(MILLIS) (already the millisecond of day) never null.
            new Case("date / INT32(DATE)", int32DateTs(), DataType.DATETIME, null, true),
            new Case("date / INT32(TIME(MILLIS))", int32TimeTs(), DataType.DATETIME, null, true)
        );
        for (Case c : cases) {
            Expression isNull = new IsNull(Source.EMPTY, attr("ts", c.declared()));
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(isNull));
            FilterPredicate fp = c.format() == null
                ? pushed.toFilterPredicate(c.schema())
                : pushed.toFilterPredicate(c.schema(), Map.of("ts", c.format()));
            if (c.pushes()) {
                assertNotNull("[" + c.name() + "] identity decode never nulls -> IS NULL must push", fp);
            } else {
                assertNull("[" + c.name() + "] decode can null -> IS NULL must decline", fp);
            }
        }
    }

    /** IS NOT NULL is never gated by decodeCanNull: a decode-minted null only grows the null-set, so IS NOT NULL over a
     * decode-can-null column (here a MICROS datetime, and a formatted INT64) still pushes. */
    public void testIsNotNullNotGatedByDecodeCanNull() {
        MessageType annotated = int64Ts(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS));
        Expression isNotNull = new IsNotNull(Source.EMPTY, attr("ts", DataType.DATETIME));
        assertNotNull(
            "IS NOT NULL over a rescaling datetime must still push",
            new ParquetPushedExpressions(List.of(isNotNull)).toFilterPredicate(annotated)
        );
        assertNotNull(
            "IS NOT NULL over a formatted date_nanos must still push",
            new ParquetPushedExpressions(List.of(new IsNotNull(Source.EMPTY, attr("ts", DataType.DATE_NANOS)))).toFilterPredicate(
                int64Ts(null),
                Map.of("ts", "epoch_second")
            )
        );
    }

    // --- the datetime arm's raw-bound decision, through the real entry point ---

    /** A millis-annotated column stores exactly what the literal holds: push the bound unchanged. */
    public void testDatetimeOverTimestampMillisPushesIdentity() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("ts")
            .named("test");
        FilterPredicate fp = new ParquetPushedExpressions(List.of(eq("ts", DataType.DATETIME, 1234L))).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("1234"));
    }

    /**
     * A declared {@code date} over a {@code TIMESTAMP(MICROS)} column decodes by TRUNCATING DIVISION
     * ({@code floorDiv(raw, 1000)}), so one decoded millisecond covers a BAND of 1000 raw micros. A bound converted
     * by plain multiplication is therefore exact for {@code >=} and {@code <}, but too STRICT for {@code <=} and
     * {@code ==}: it excludes the residue of the band and prunes row groups holding matching rows.
     *
     * <p>Raw {@code 1_000_500} decodes to {@code 1000}ms, so {@code ts <= 1000ms} matches it. Pushing
     * {@code ltEq(1_000_000)} prunes a group whose min is {@code 1_000_500} — the row is lost, unrecoverably, since a
     * pruned group is never decoded. The true bound is the TOP of the band: {@code 1_000_999}.
     *
     * <p>Reachable only because this PR made {@code date} declarable over {@code TIMESTAMP(MICROS)}.
     */
    public void testDatetimeOverTimestampMicrosLteCoversTheResidueBand() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test");
        Expression expr = new LessThanOrEqual(Source.EMPTY, attr("ts", DataType.DATETIME), lit(1000L, DataType.DATETIME), null);
        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull("a <= bound over a truncating decode is pushable — as the top of the band", fp);
        assertThat(
            "must push the residue band's top (1_000_999), not its floor (1_000_000), or rows in the band are pruned",
            fp.toString(),
            containsString("1000999")
        );
    }

    /** The {@code ==} twin: one decoded milli is a 1000-micro band, so a point bound prunes the rest of it. */
    public void testDatetimeOverTimestampMicrosEqDoesNotPruneTheResidueBand() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test");
        FilterPredicate fp = new ParquetPushedExpressions(List.of(eq("ts", DataType.DATETIME, 1000L))).toFilterPredicate(schema);
        assertNotNull("equality over a truncating decode is pushable as the band it covers", fp);
        // The band, not a point: raw 1_000_000..1_000_999 all decode to 1000ms, so all must survive the predicate.
        assertThat("must keep the band's floor", fp.toString(), containsString("1000000"));
        assertThat("must keep the band's top — a point eq would drop raw 1_000_500", fp.toString(), containsString("1000999"));
    }

    /** A micros-annotated column stores 1000x the literal's unit; the bound must be scaled to match the stats. */
    public void testDatetimeOverTimestampMicrosScalesTheBound() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test");
        FilterPredicate fp = new ParquetPushedExpressions(List.of(eq("ts", DataType.DATETIME, 1234L))).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("1234000"));
    }

    /** Past ~year 2262 the nanos-scaled bound overflows a long: decline rather than wrap into a wrong row group. */
    public void testDatetimeOverTimestampNanosDeclinesOnOverflow() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("ts")
            .named("test");
        assertNull(new ParquetPushedExpressions(List.of(eq("ts", DataType.DATETIME, Long.MAX_VALUE / 1000))).toFilterPredicate(schema));
    }

    /** A bare INT64 with NO declared format is the fused identity read — it stores epoch millis already. */
    public void testDatetimeOverBareInt64PushesIdentityWithoutAFormat() {
        MessageType schema = Types.buildMessage().required(INT64).named("ts").named("test");
        FilterPredicate fp = new ParquetPushedExpressions(List.of(eq("ts", DataType.DATETIME, 5678L))).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("5678"));
    }

    /**
     * The bug this arm exists to prevent: a declared {@code epoch_second} scales the scan x1000 while the row-group
     * statistics stay in seconds. The bound must be divided back, never pushed verbatim.
     */
    public void testDatetimeWithDeclaredEpochSecondDividesTheBoundBackToSeconds() {
        MessageType schema = Types.buildMessage().required(INT64).named("ts").named("test");
        FilterPredicate fp = new ParquetPushedExpressions(List.of(eq("ts", DataType.DATETIME, 1704067200000L))).toFilterPredicate(
            schema,
            Map.of("ts", "epoch_second")
        );
        assertNotNull(fp);
        assertThat("the raw seconds bound, not the millis literal", fp.toString(), containsString("1704067200"));
        assertThat(fp.toString(), not(containsString("1704067200000")));
    }

    /** epoch_millis is the exact identity on a datetime: keep pushing it. */
    public void testDatetimeWithDeclaredEpochMillisPushesIdentity() {
        MessageType schema = Types.buildMessage().required(INT64).named("ts").named("test");
        FilterPredicate fp = new ParquetPushedExpressions(List.of(eq("ts", DataType.DATETIME, 1704067200000L))).toFilterPredicate(
            schema,
            Map.of("ts", "epoch_millis")
        );
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("1704067200000"));
    }

    /** A calendar format parses digits non-linearly — no scale exists, so no bound can be pushed. */
    public void testDatetimeWithCalendarFormatDeclines() {
        MessageType schema = Types.buildMessage().required(INT64).named("ts").named("test");
        assertNull(
            new ParquetPushedExpressions(List.of(eq("ts", DataType.DATETIME, 1704067200000L))).toFilterPredicate(
                schema,
                Map.of("ts", "yyyyMMdd")
            )
        );
    }

    /** A format composed on top of an annotation's own transform is not a single scale: decline. */
    public void testDatetimeWithFormatOverAnnotatedColumnDeclines() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test");
        assertNull(
            new ParquetPushedExpressions(List.of(eq("ts", DataType.DATETIME, 1704067200000L))).toFilterPredicate(
                schema,
                Map.of("ts", "epoch_second")
            )
        );
    }

    /**
     * The regression the deleted {@code convertMillisToPhysical} caused: its identity fall-through pushed a millis
     * bound for ANY annotation it did not recognise. A {@code TIME(MICROS)} column's scan scales x1000, so the raw
     * statistics are 1000x off the bound — decline instead of guessing.
     */
    public void testDatetimeOverTimeMicrosDeclinesRatherThanAssumingIdentity() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .named("test");
        assertNull(new ParquetPushedExpressions(List.of(eq("ts", DataType.DATETIME, 1234L))).toFilterPredicate(schema));
    }

    // --- predicateColumnNames tests ---

    public void testPredicateColumnNamesSingleComparison() {
        Expression expr = new GreaterThan(Source.EMPTY, attr("status", DataType.LONG), lit(200L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));
        assertEquals(Set.of("status"), pushed.predicateColumnNames());
    }

    public void testPredicateColumnNamesAndTwoColumns() {
        Expression left = new GreaterThan(Source.EMPTY, attr("age", DataType.LONG), lit(18L, DataType.LONG), null);
        Expression right = new LessThan(Source.EMPTY, attr("score", DataType.LONG), lit(100L, DataType.LONG), null);
        Expression and = new And(Source.EMPTY, left, right);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(and));
        assertEquals(Set.of("age", "score"), pushed.predicateColumnNames());
    }

    public void testPredicateColumnNamesDeduplicated() {
        Expression expr1 = new GreaterThan(Source.EMPTY, attr("x", DataType.LONG), lit(1L, DataType.LONG), null);
        Expression expr2 = new LessThan(Source.EMPTY, attr("x", DataType.LONG), lit(10L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr1, expr2));
        assertEquals(Set.of("x"), pushed.predicateColumnNames());
    }

    public void testPredicateColumnNamesNestedAndOrNot() {
        Expression a = new GreaterThan(Source.EMPTY, attr("col_a", DataType.LONG), lit(1L, DataType.LONG), null);
        Expression b = new LessThan(Source.EMPTY, attr("col_b", DataType.LONG), lit(5L, DataType.LONG), null);
        Expression c = new Equals(Source.EMPTY, attr("col_c", DataType.LONG), lit(0L, DataType.LONG), null);
        Expression and = new And(Source.EMPTY, a, b);
        Expression not = new Not(Source.EMPTY, c);
        Expression or = new Or(Source.EMPTY, and, not);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(or));
        assertEquals(Set.of("col_a", "col_b", "col_c"), pushed.predicateColumnNames());
    }

    public void testPredicateColumnNamesEmpty() {
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of());
        assertEquals(Set.of(), pushed.predicateColumnNames());
    }

    // --- TranslatedFilter exactness tests ---
    //
    // Important: these tests verify TranslatedFilter#allConjunctsExact() and
    // temporalBoundsColumns(), which gate OptimizedParquetColumnIterator's trivially-passes
    // shortcut. DO NOT weaken these tests — they are the unit-level guard for
    // OptimizedFilteredReaderTests.testPushedExpressionsLikeWithStatsTrivialEqDoesNotLeak and
    // residual coercion safety.

    public void testTranslatedFilterExactnessLikeAlone() {
        // Bare LIKE: YES, doesn't translate -> allConjunctsExact must be false.
        MessageType schema = Types.buildMessage()
            .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .named("schema");
        Expression like = new WildcardLike(Source.EMPTY, attr("url", DataType.KEYWORD), new WildcardPattern("*google*"));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(like));
        assertFalse("bare LIKE is YES-eligible and untranslatable", pushed.toTranslatedFilter(schema, Map.of()).allConjunctsExact());
    }

    public void testTranslatedFilterExactnessLikeAndEquals() {
        // The exact realistic shape that caused the trivially-passes leak: LIKE (YES, untranslatable)
        // AND'd with a comparator (RECHECK, translatable). allConjunctsExact must be false.
        MessageType schema = Types.buildMessage()
            .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .required(INT64)
            .named("status")
            .named("schema");
        Expression like = new WildcardLike(Source.EMPTY, attr("url", DataType.KEYWORD), new WildcardPattern("*google*"));
        Expression statusEq = new Equals(Source.EMPTY, attr("status", DataType.LONG), lit(200L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(like, statusEq));
        assertFalse(
            "YES LIKE is silently absent from the FilterPredicate",
            pushed.toTranslatedFilter(schema, Map.of()).allConjunctsExact()
        );
    }

    public void testTranslatedFilterExactnessAllTranslatable() {
        // Only translatable comparators: allConjunctsExact must be true so the trivially-passes
        // shortcut still fires for the common single-conjunct/all-comparator case.
        MessageType schema = Types.buildMessage().required(INT64).named("status").named("schema");
        Expression statusEq = new Equals(Source.EMPTY, attr("status", DataType.LONG), lit(200L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(statusEq));
        assertTrue(
            "all-translatable filters must still benefit from the trivially-passes shortcut",
            pushed.toTranslatedFilter(schema, Map.of()).allConjunctsExact()
        );
    }

    public void testTranslatedFilterExactnessUntranslatableRecheck() {
        // INT96 datetime: canConvert=true but translation returns null. Even as RECHECK,
        // untranslatable conjuncts must decline all-match so early projected-column coercion
        // cannot run before residual filtering rejects rows.
        MessageType schema = Types.buildMessage().required(INT96).named("ts").named("schema");
        Expression tsEq = new Equals(Source.EMPTY, attr("ts", DataType.DATETIME), lit(1700000000000L, DataType.DATETIME), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(tsEq));
        assertFalse(
            "untranslatable RECHECK conjuncts must decline all-match",
            pushed.toTranslatedFilter(schema, Map.of()).allConjunctsExact()
        );
    }

    public void testTranslatedFilterExactnessNotLike() {
        // Not(WildcardLike) is YES-eligible per isFullyEvaluable and untranslatable.
        MessageType schema = Types.buildMessage()
            .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .named("schema");
        Expression like = new WildcardLike(Source.EMPTY, attr("url", DataType.KEYWORD), new WildcardPattern("*google*"));
        Expression notLike = new Not(Source.EMPTY, like);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(notLike));
        assertFalse("Not(LIKE) is YES-eligible and untranslatable", pushed.toTranslatedFilter(schema, Map.of()).allConjunctsExact());
    }

    public void testTranslatedFilterExactnessEmpty() {
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of());
        MessageType schema = Types.buildMessage().required(INT64).named("status").named("schema");
        assertFalse(
            "empty expression list cannot take all-match shortcut",
            pushed.toTranslatedFilter(schema, Map.of()).allConjunctsExact()
        );
    }

    public void testTranslatedFilterExactnessBareStartsWith() {
        // Bare StartsWith on STRING-annotated BINARY translates exactly to a prefix range.
        MessageType schema = Types.buildMessage()
            .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .named("schema");
        Expression sw = new StartsWith(Source.EMPTY, attr("url", DataType.KEYWORD), lit(new BytesRef("https://"), DataType.KEYWORD));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(sw));
        assertTrue(
            "bare StartsWith translates to an exact range FilterPredicate",
            pushed.toTranslatedFilter(schema, Map.of()).allConjunctsExact()
        );
    }

    public void testTranslatedFilterExactnessNotStartsWith() {
        // Not(StartsWith) on STRING-annotated BINARY is YES-eligible and exactly translatable.
        MessageType schema = Types.buildMessage()
            .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .named("schema");
        Expression sw = new StartsWith(Source.EMPTY, attr("url", DataType.KEYWORD), lit(new BytesRef("https://"), DataType.KEYWORD));
        Expression notSw = new Not(Source.EMPTY, sw);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(notSw));
        assertTrue(
            "Not(StartsWith) on STRING column is exactly translatable",
            pushed.toTranslatedFilter(schema, Map.of()).allConjunctsExact()
        );
    }

    public void testTranslatedFilterStartsWithUpperBoundExactness() {
        MessageType schema = Types.buildMessage()
            .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("s")
            .named("schema");

        // Plain ASCII prefix: upper bound differs only in the last byte -> stays exact.
        ParquetPushedExpressions.TranslatedFilter ascii = new ParquetPushedExpressions(
            List.of(new StartsWith(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("abc"), DataType.KEYWORD)))
        ).toTranslatedFilter(schema, Map.of());
        assertNotNull(ascii.predicate());
        assertTrue(ascii.allConjunctsExact());

        // Bumping "¿" (C2 BF) yields C3 80 (changes first byte too) -> raw [C2 BF, C3 80) admits C2 FF.
        ParquetPushedExpressions.TranslatedFilter invertedQuestion = new ParquetPushedExpressions(
            List.of(new StartsWith(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("\u00BF"), DataType.KEYWORD)))
        ).toTranslatedFilter(schema, Map.of());
        assertNotNull(invertedQuestion.predicate());
        assertFalse(invertedQuestion.allConjunctsExact());

        // Bumping "\x7F" yields C2 80 (length grows 1 -> 2) -> raw [7F, C2 80) admits 0x80.
        ParquetPushedExpressions.TranslatedFilter del = new ParquetPushedExpressions(
            List.of(new StartsWith(Source.EMPTY, attr("s", DataType.KEYWORD), lit(new BytesRef("\u007F"), DataType.KEYWORD)))
        ).toTranslatedFilter(schema, Map.of());
        assertNotNull(del.predicate());
        assertFalse(del.allConjunctsExact());

        // Trailing U+10FFFF leaves no single-byte bump (upper == null) -> non-exact.
        ParquetPushedExpressions.TranslatedFilter maxCodePoint = new ParquetPushedExpressions(
            List.of(
                new StartsWith(
                    Source.EMPTY,
                    attr("s", DataType.KEYWORD),
                    lit(new BytesRef(Character.toString(Character.MAX_CODE_POINT)), DataType.KEYWORD)
                )
            )
        ).toTranslatedFilter(schema, Map.of());
        assertNotNull(maxCodePoint.predicate());
        assertFalse(maxCodePoint.allConjunctsExact());
    }

    public void testTranslatedFilterExactnessRules() {
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .named("code")
            .required(INT32)
            .as(LogicalTypeAnnotation.intType(32, false))
            .named("u32")
            .required(INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
            .named("raw_bin")
            .named("schema");

        Expression codeIn = new In(
            Source.EMPTY,
            attr("code", DataType.INTEGER),
            List.of(lit(10, DataType.INTEGER), lit(11, DataType.INTEGER))
        );
        Expression startsWith = new StartsWith(Source.EMPTY, attr("x", DataType.KEYWORD), lit(new BytesRef("abc"), DataType.KEYWORD));
        assertTrue(new ParquetPushedExpressions(List.of(codeIn, startsWith)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
        assertTrue(
            new ParquetPushedExpressions(List.of(new And(Source.EMPTY, codeIn, startsWith))).toTranslatedFilter(schema, Map.of())
                .allConjunctsExact()
        );

        // Residual RECHECK conjunct dropped by footer translation (string-backed declared LONG `x >= 40`)
        Expression xGte40 = new GreaterThanOrEqual(Source.EMPTY, attr("x", DataType.LONG), lit(40L, DataType.LONG), null);
        assertFalse(new ParquetPushedExpressions(List.of(codeIn, xGte40)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
        assertFalse(
            new ParquetPushedExpressions(List.of(new And(Source.EMPTY, codeIn, xGte40))).toTranslatedFilter(schema, Map.of())
                .allConjunctsExact()
        );

        // Exact scalar membership / closed / inclusive MV comparisons on flat signed integers preserve exactness
        Expression mvContains = new MvContains(Source.EMPTY, attr("code", DataType.INTEGER), lit(10, DataType.INTEGER));
        Expression mvIntersects = new MvIntersects(Source.EMPTY, attr("code", DataType.INTEGER), lit(List.of(10, 11), DataType.INTEGER));
        Expression mvInRangeClosed = new MvInRange(
            Source.EMPTY,
            attr("code", DataType.INTEGER),
            lit(10, DataType.INTEGER),
            lit(12, DataType.INTEGER)
        );
        Expression mvGreaterInclusive = new MvGreater(
            Source.EMPTY,
            attr("code", DataType.INTEGER),
            lit(10, DataType.INTEGER),
            new MapExpression(
                Source.EMPTY,
                List.of(Literal.keyword(Source.EMPTY, "include_bound"), new Literal(Source.EMPTY, true, DataType.BOOLEAN))
            )
        );
        Expression mvLessInclusive = new MvLess(
            Source.EMPTY,
            attr("code", DataType.INTEGER),
            lit(12, DataType.INTEGER),
            new MapExpression(
                Source.EMPTY,
                List.of(Literal.keyword(Source.EMPTY, "include_bound"), new Literal(Source.EMPTY, true, DataType.BOOLEAN))
            )
        );
        assertTrue(new ParquetPushedExpressions(List.of(codeIn, mvContains)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
        assertTrue(new ParquetPushedExpressions(List.of(mvIntersects)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
        assertTrue(new ParquetPushedExpressions(List.of(mvInRangeClosed)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
        assertTrue(new ParquetPushedExpressions(List.of(mvGreaterInclusive)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
        assertTrue(new ParquetPushedExpressions(List.of(mvLessInclusive)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());

        // Strict MV_GREATER / MV_LESS and half-open MV_IN_RANGE decline exactness
        Expression mvGreaterStrict = new MvGreater(Source.EMPTY, attr("code", DataType.INTEGER), lit(10, DataType.INTEGER));
        Expression mvLessStrict = new MvLess(Source.EMPTY, attr("code", DataType.INTEGER), lit(12, DataType.INTEGER));
        assertFalse(
            new ParquetPushedExpressions(List.of(codeIn, mvGreaterStrict)).toTranslatedFilter(schema, Map.of()).allConjunctsExact()
        );
        assertFalse(new ParquetPushedExpressions(List.of(mvLessStrict)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
        Expression mvInRangeHalfOpen = new MvInRange(
            Source.EMPTY,
            attr("code", DataType.INTEGER),
            lit(10, DataType.INTEGER),
            lit(12, DataType.INTEGER),
            new MapExpression(
                Source.EMPTY,
                List.of(
                    Literal.keyword(Source.EMPTY, "include_lower"),
                    new Literal(Source.EMPTY, false, DataType.BOOLEAN),
                    Literal.keyword(Source.EMPTY, "include_upper"),
                    new Literal(Source.EMPTY, true, DataType.BOOLEAN)
                )
            )
        );
        assertFalse(new ParquetPushedExpressions(List.of(mvInRangeHalfOpen)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());

        // TIMESTAMP(MICROS) value predicates keep exactness and record ts in temporalBoundsColumns; IS NOT NULL declines
        Expression tsGte = new GreaterThanOrEqual(Source.EMPTY, attr("ts", DataType.DATE_NANOS), lit(1000L, DataType.DATE_NANOS), null);
        ParquetPushedExpressions.TranslatedFilter tsTranslated = new ParquetPushedExpressions(List.of(codeIn, tsGte)).toTranslatedFilter(
            schema,
            Map.of()
        );
        assertTrue(tsTranslated.allConjunctsExact());
        assertEquals(Set.of(ColumnPath.get("ts")), tsTranslated.temporalBoundsColumns());
        Expression tsIsNotNull = new IsNotNull(Source.EMPTY, attr("ts", DataType.DATE_NANOS));
        assertFalse(new ParquetPushedExpressions(List.of(codeIn, tsIsNotNull)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());

        // UINT_32 declared INTEGER keeps FilterPredicate pruning but declines all-match exactness
        Expression u32AsInt = new MvContains(Source.EMPTY, attr("u32", DataType.INTEGER), lit(-1, DataType.INTEGER));
        ParquetPushedExpressions.TranslatedFilter u32Translated = new ParquetPushedExpressions(List.of(u32AsInt)).toTranslatedFilter(
            schema,
            Map.of()
        );
        assertNotNull(u32Translated.predicate());
        assertFalse(u32Translated.allConjunctsExact());

        // Annotation-independent UTF-8 rule:
        // - Positive EQ, IN, MV_CONTAINS, MV_INTERSECTS, STARTS_WITH are exact for any valid UTF-8
        // literal (including U+FFFD), because raw bytes equal to a valid encoding decode unchanged.
        // - Negated NOT_EQ, NOT(EQ), NOT IN, NOT STARTS_WITH decline when a literal contains U+FFFD.
        // - Ordered BINARY comparisons (GT/GTE/LT/LTE/Range/MV_*) are exact iff every literal is pure ASCII.
        Expression rawStartsWith = new StartsWith(
            Source.EMPTY,
            attr("raw_bin", DataType.KEYWORD),
            lit(new BytesRef("abc"), DataType.KEYWORD)
        );
        assertTrue(new ParquetPushedExpressions(List.of(rawStartsWith)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
        assertTrue(
            new ParquetPushedExpressions(List.of(new Not(Source.EMPTY, rawStartsWith))).toTranslatedFilter(schema, Map.of())
                .allConjunctsExact()
        );
        Expression rawEq = eq("raw_bin", DataType.KEYWORD, new BytesRef("abc"));
        assertTrue(new ParquetPushedExpressions(List.of(rawEq)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
        Expression rawIn = new In(
            Source.EMPTY,
            attr("raw_bin", DataType.KEYWORD),
            List.of(lit(new BytesRef("abc"), DataType.KEYWORD), lit(new BytesRef("def"), DataType.KEYWORD))
        );
        assertTrue(new ParquetPushedExpressions(List.of(rawIn)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());

        for (String binCol : List.of("x", "raw_bin")) {
            Expression posReplacementStartsWith = new StartsWith(
                Source.EMPTY,
                attr(binCol, DataType.KEYWORD),
                lit(new BytesRef("\uFFFD"), DataType.KEYWORD)
            );
            assertTrue(
                new ParquetPushedExpressions(List.of(posReplacementStartsWith)).toTranslatedFilter(schema, Map.of()).allConjunctsExact()
            );

            Expression notReplacementStartsWith = new Not(Source.EMPTY, posReplacementStartsWith);
            ParquetPushedExpressions.TranslatedFilter replTranslated = new ParquetPushedExpressions(List.of(notReplacementStartsWith))
                .toTranslatedFilter(schema, Map.of());
            assertNotNull(replTranslated.predicate());
            assertFalse(replTranslated.allConjunctsExact());

            Expression replEq = eq(binCol, DataType.KEYWORD, new BytesRef("a\uFFFD"));
            assertTrue(new ParquetPushedExpressions(List.of(replEq)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
            assertFalse(
                new ParquetPushedExpressions(List.of(new Not(Source.EMPTY, replEq))).toTranslatedFilter(schema, Map.of())
                    .allConjunctsExact()
            );
            Expression replNotEq = new NotEquals(
                Source.EMPTY,
                attr(binCol, DataType.KEYWORD),
                lit(new BytesRef("a\uFFFD"), DataType.KEYWORD),
                null
            );
            assertFalse(new ParquetPushedExpressions(List.of(replNotEq)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());

            Expression replIn = new In(
                Source.EMPTY,
                attr(binCol, DataType.KEYWORD),
                List.of(lit(new BytesRef("ok"), DataType.KEYWORD), lit(new BytesRef("\uFFFD"), DataType.KEYWORD))
            );
            assertTrue(new ParquetPushedExpressions(List.of(replIn)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
            assertFalse(
                new ParquetPushedExpressions(List.of(new Not(Source.EMPTY, replIn))).toTranslatedFilter(schema, Map.of())
                    .allConjunctsExact()
            );

            Expression asciiOrderedBin = new GreaterThan(
                Source.EMPTY,
                attr(binCol, DataType.KEYWORD),
                lit(new BytesRef("a"), DataType.KEYWORD),
                null
            );
            assertTrue(new ParquetPushedExpressions(List.of(asciiOrderedBin)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
            assertTrue(
                new ParquetPushedExpressions(List.of(new Not(Source.EMPTY, asciiOrderedBin))).toTranslatedFilter(schema, Map.of())
                    .allConjunctsExact()
            );

            Expression nonAsciiOrderedBin = new GreaterThan(
                Source.EMPTY,
                attr(binCol, DataType.KEYWORD),
                lit(new BytesRef("\u00E9"), DataType.KEYWORD),
                null
            );
            assertFalse(new ParquetPushedExpressions(List.of(nonAsciiOrderedBin)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
        }

        // Out-of-range DATE bounds and IN elements must never wrap to INT32.
        MessageType dateSchema = Types.buildMessage().required(INT32).as(LogicalTypeAnnotation.dateType()).named("ts").named("date_schema");
        long twoTo32DaysMillis = 371_085_174_374_400_000L;
        ParquetPushedExpressions.TranslatedFilter outOfRangeDateCmp = new ParquetPushedExpressions(
            List.of(new GreaterThanOrEqual(Source.EMPTY, attr("ts", DataType.DATETIME), lit(twoTo32DaysMillis, DataType.DATETIME), null))
        ).toTranslatedFilter(dateSchema, Map.of());
        assertNull(outOfRangeDateCmp.predicate());
        assertFalse(outOfRangeDateCmp.allConjunctsExact());

        ParquetPushedExpressions.TranslatedFilter outOfRangeDateIn = new ParquetPushedExpressions(
            List.of(
                new In(
                    Source.EMPTY,
                    attr("ts", DataType.DATETIME),
                    List.of(lit(86_400_000L, DataType.DATETIME), lit(twoTo32DaysMillis, DataType.DATETIME))
                )
            )
        ).toTranslatedFilter(dateSchema, Map.of());
        assertEquals(FilterApi.in(FilterApi.intColumn("ts"), Set.of(1)), outOfRangeDateIn.predicate());
        assertTrue(outOfRangeDateIn.allConjunctsExact());

        ParquetPushedExpressions.TranslatedFilter allOutOfRangeDateIn = new ParquetPushedExpressions(
            List.of(new In(Source.EMPTY, attr("ts", DataType.DATETIME), List.of(lit(twoTo32DaysMillis, DataType.DATETIME))))
        ).toTranslatedFilter(dateSchema, Map.of());
        assertNull(allOutOfRangeDateIn.predicate());
        assertFalse(allOutOfRangeDateIn.allConjunctsExact());

        // Total conversions for plain INT64 / TIMESTAMP(MICROS) declared DATE keep exactness;
        // plain INT64 declared UNSIGNED_LONG keeps exactness with per-row-group non-negative bounds.
        MessageType declaredSchema = Types.buildMessage()
            .required(INT64)
            .named("plain_i64")
            .required(INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts_micros")
            .named("declared_schema");
        Expression plainAsDate = new GreaterThanOrEqual(
            Source.EMPTY,
            attr("plain_i64", DataType.DATETIME),
            lit(1_704_067_200_000L, DataType.DATETIME),
            null
        );
        assertTrue(
            new ParquetPushedExpressions(List.of(plainAsDate)).toTranslatedFilter(declaredSchema, Map.of(), Set.of("plain_i64"))
                .allConjunctsExact()
        );
        assertFalse(new ParquetPushedExpressions(List.of(plainAsDate)).toTranslatedFilter(declaredSchema, Map.of()).allConjunctsExact());
        Expression microsAsDate = new GreaterThanOrEqual(
            Source.EMPTY,
            attr("ts_micros", DataType.DATETIME),
            lit(1_704_067_200_000L, DataType.DATETIME),
            null
        );
        assertTrue(
            new ParquetPushedExpressions(List.of(microsAsDate)).toTranslatedFilter(declaredSchema, Map.of(), Set.of("ts_micros"))
                .allConjunctsExact()
        );
        assertFalse(new ParquetPushedExpressions(List.of(microsAsDate)).toTranslatedFilter(declaredSchema, Map.of()).allConjunctsExact());
        Expression plainAsUnsigned = eq("plain_i64", DataType.UNSIGNED_LONG, ParquetColumnDecoding.encodeUnsignedLong(1L));
        ParquetPushedExpressions.TranslatedFilter unsignedTranslated = new ParquetPushedExpressions(List.of(plainAsUnsigned))
            .toTranslatedFilter(declaredSchema, Map.of(), Set.of("plain_i64"));
        assertTrue(unsignedTranslated.allConjunctsExact());
        assertFalse(
            new ParquetPushedExpressions(List.of(plainAsUnsigned)).toTranslatedFilter(declaredSchema, Map.of()).allConjunctsExact()
        );

        // Untranslatable YES conjunct and Not(In(..., null))
        Expression like = new WildcardLike(Source.EMPTY, attr("x", DataType.KEYWORD), new WildcardPattern("*a*"));
        assertFalse(new ParquetPushedExpressions(List.of(codeIn, like)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
        Expression notInWithNull = new Not(
            Source.EMPTY,
            new In(Source.EMPTY, attr("code", DataType.INTEGER), List.of(lit(10, DataType.INTEGER), lit(null, DataType.INTEGER)))
        );
        assertFalse(new ParquetPushedExpressions(List.of(notInWithNull)).toTranslatedFilter(schema, Map.of()).allConjunctsExact());
    }

    public void testMvIntersectsNonLiteralWithConvertibleConjunctDeclinesArmOnly() {
        MessageType schema = Types.buildMessage()
            .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("tags")
            .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("other_col")
            .required(INT32)
            .named("code")
            .named("schema");

        Expression expr = new And(
            Source.EMPTY,
            new MvIntersects(Source.EMPTY, attr("tags", DataType.KEYWORD), attr("other_col", DataType.KEYWORD)),
            eq("code", DataType.INTEGER, 10)
        );
        ParquetPushedExpressions.TranslatedFilter translated = new ParquetPushedExpressions(List.of(expr)).toTranslatedFilter(
            schema,
            Map.of()
        );
        assertEquals(FilterApi.eq(FilterApi.intColumn("code"), 10), translated.predicate());
        assertFalse(translated.allConjunctsExact());
    }

    public void testNotStartsWithTranslatesToFilterPredicate() {
        // Asserts the actual FilterPredicate emitted for Not(StartsWith) is non-null and is a
        // Not over the StartsWith range. Apache-mr internally expands NOT(range) into the
        // canonical OR-of-comparators when applying row-group / page stats.
        MessageType schema = Types.buildMessage()
            .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .named("schema");
        Expression sw = new StartsWith(Source.EMPTY, attr("url", DataType.KEYWORD), lit(new BytesRef("/admin/"), DataType.KEYWORD));
        Expression notSw = new Not(Source.EMPTY, sw);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(notSw));
        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull("Not(StartsWith) must translate so row-group pruning can apply", fp);
        assertThat(fp.toString(), containsString("not("));
    }

    // -----------------------------------------------------------------------------------
    // DOUBLE pushdown is unsafe when the physical column is NOT a native FLOAT/DOUBLE:
    // parquet-mr's SchemaCompatibilityValidator rejects a doubleColumn predicate against an
    // INT32/INT64/FIXED_LEN_BYTE_ARRAY/BINARY physical column at RowGroupFilter time (throws
    // IllegalArgumentException), so any DECIMAL- or Float16-encoded column read as ESQL DOUBLE
    // would crash a stats-based read. Build*Predicate / translateIn must peek at the file
    // schema and refuse to translate those shapes, leaving the row to RECHECK / late-mat.
    // These tests fail today (the predicate is built unconditionally) and pass after the fix.
    // -----------------------------------------------------------------------------------

    public void testDoubleEqAgainstDecimalInt32IsNotPushed() {
        MessageType schema = Types.buildMessage().required(INT32).as(decimalType(2, 9)).named("price").named("test");
        Expression expr = eq("price", DataType.DOUBLE, 100.0);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        assertNull("DOUBLE predicate against INT32+DECIMAL must be suppressed", pushed.toFilterPredicate(schema));
    }

    public void testDoubleEqAgainstDecimalInt64IsNotPushed() {
        MessageType schema = Types.buildMessage().required(INT64).as(decimalType(2, 18)).named("price").named("test");
        Expression expr = eq("price", DataType.DOUBLE, 100.0);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        assertNull("DOUBLE predicate against INT64+DECIMAL must be suppressed", pushed.toFilterPredicate(schema));
    }

    public void testDoubleEqAgainstDecimalFixedLenBinaryIsNotPushed() {
        MessageType schema = Types.buildMessage()
            .required(FIXED_LEN_BYTE_ARRAY)
            .length(16)
            .as(decimalType(2, 30))
            .named("price")
            .named("test");
        Expression expr = eq("price", DataType.DOUBLE, 100.0);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        assertNull("DOUBLE predicate against FIXED_LEN_BYTE_ARRAY+DECIMAL must be suppressed", pushed.toFilterPredicate(schema));
    }

    public void testDoubleEqAgainstFloatIsNotPushed() {
        MessageType schema = Types.buildMessage().required(FLOAT).named("ratio").named("test");
        Expression expr = eq("ratio", DataType.DOUBLE, 0.5);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        assertNull("DOUBLE predicate against FLOAT physical must be suppressed", pushed.toFilterPredicate(schema));
    }

    public void testDoubleEqAgainstFloat16IsNotPushed() {
        MessageType schema = Types.buildMessage().required(FIXED_LEN_BYTE_ARRAY).length(2).as(float16Type()).named("ratio").named("test");
        Expression expr = eq("ratio", DataType.DOUBLE, 0.5);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        assertNull("DOUBLE predicate against FIXED_LEN_BYTE_ARRAY(2)+Float16 must be suppressed", pushed.toFilterPredicate(schema));
    }

    public void testDoubleInAgainstDecimalInt32IsNotPushed() {
        MessageType schema = Types.buildMessage().required(INT32).as(decimalType(2, 9)).named("price").named("test");
        Expression inExpr = new In(
            Source.EMPTY,
            attr("price", DataType.DOUBLE),
            List.of(lit(100.0, DataType.DOUBLE), lit(200.0, DataType.DOUBLE))
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(inExpr));

        assertNull("IN over DOUBLE against INT32+DECIMAL must be suppressed", pushed.toFilterPredicate(schema));
    }

    public void testDoubleRangeAgainstDecimalInt32IsNotPushed() {
        // Range routes through buildPredicate twice (lower + upper); both must return null so
        // the And built around them collapses and the whole Range is suppressed.
        MessageType schema = Types.buildMessage().required(INT32).as(decimalType(2, 9)).named("price").named("test");
        Expression range = new Range(
            Source.EMPTY,
            attr("price", DataType.DOUBLE),
            lit(10.0, DataType.DOUBLE),
            true,
            lit(100.0, DataType.DOUBLE),
            true,
            ZoneOffset.UTC
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(range));

        assertNull("Range over DOUBLE against INT32+DECIMAL must be suppressed", pushed.toFilterPredicate(schema));
    }

    public void testDoubleEqAgainstNativeDoubleColumnIsPushed() {
        // No-regression: native DOUBLE physical must keep going through pushdown unchanged.
        MessageType schema = Types.buildMessage().required(DOUBLE).named("score").named("test");
        Expression expr = eq("score", DataType.DOUBLE, 0.5);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("score"));
    }

    public void testDoublePredicateWithSignedZeroOrNanIsNotPushed() {
        MessageType schema = Types.buildMessage().required(DOUBLE).named("score").named("test");
        Attribute score = attr("score", DataType.DOUBLE);
        assertNull("eq(0.0) must not reach parquet-java stats", predicateFor(schema, eq("score", DataType.DOUBLE, 0.0)));
        assertNull("eq(-0.0) must not reach parquet-java stats", predicateFor(schema, eq("score", DataType.DOUBLE, -0.0)));
        assertNull("eq(NaN) must not reach parquet-java stats", predicateFor(schema, eq("score", DataType.DOUBLE, Double.NaN)));
        assertNull(
            "gte(0.0) must not reach parquet-java stats",
            predicateFor(schema, new GreaterThanOrEqual(Source.EMPTY, score, lit(0.0, DataType.DOUBLE), null))
        );
        assertNull(
            "lte(-0.0) must not reach parquet-java stats",
            predicateFor(schema, new LessThanOrEqual(Source.EMPTY, score, lit(-0.0, DataType.DOUBLE), null))
        );
        assertNull(
            "IN containing 0.0 must not reach parquet-java stats",
            predicateFor(schema, new In(Source.EMPTY, score, List.of(lit(0.0, DataType.DOUBLE), lit(5.0, DataType.DOUBLE))))
        );
        assertNull(
            "NOT(eq(0.0)) declines because the inner does",
            predicateFor(schema, new Not(Source.EMPTY, eq("score", DataType.DOUBLE, 0.0)))
        );
        assertNull(
            "notEq(5.0) can drop a {5.0, NaN} group",
            predicateFor(schema, new NotEquals(Source.EMPTY, score, lit(5.0, DataType.DOUBLE), null))
        );
        assertNull(
            "NOT(gt(5.0)) inverts to lte and can drop {6.0, NaN}",
            predicateFor(schema, new Not(Source.EMPTY, new GreaterThan(Source.EMPTY, score, lit(5.0, DataType.DOUBLE), null)))
        );
        assertNull("NOT(eq(5.0)) inverts to notEq", predicateFor(schema, new Not(Source.EMPTY, eq("score", DataType.DOUBLE, 5.0))));
        assertNull(
            "NOT(IN(5.0, 6.0)) inverts to notIn",
            predicateFor(
                schema,
                new Not(Source.EMPTY, new In(Source.EMPTY, score, List.of(lit(5.0, DataType.DOUBLE), lit(6.0, DataType.DOUBLE))))
            )
        );
        assertNotNull("eq(0.5) stays pushed", predicateFor(schema, eq("score", DataType.DOUBLE, 0.5)));
        assertNotNull(
            "gt(5.0) of a finite non-zero stays pushed",
            predicateFor(schema, new GreaterThan(Source.EMPTY, score, lit(5.0, DataType.DOUBLE), null))
        );
        assertNotNull(
            "IN of non-zero finites stays pushed",
            predicateFor(schema, new In(Source.EMPTY, score, List.of(lit(1.0, DataType.DOUBLE), lit(5.0, DataType.DOUBLE))))
        );
    }

    // A DECIMAL(scale>0) column reached via a *declared* long/integer/keyword pushed the literal
    // against the column's *unscaled* on-disk stats (e.g. `price = 123` against stats stored as
    // 12300 for scale=2).

    public void testLongEqAgainstDecimalInt64IsNotPushed() {
        MessageType schema = Types.buildMessage().required(INT64).as(decimalType(2, 18)).named("price").named("test");
        Expression expr = eq("price", DataType.LONG, 123L);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        assertNull("LONG predicate against INT64+DECIMAL(scale>0) must be suppressed", pushed.toFilterPredicate(schema));
    }

    public void testLongInAgainstDecimalInt64IsNotPushed() {
        MessageType schema = Types.buildMessage().required(INT64).as(decimalType(2, 18)).named("price").named("test");
        Expression inExpr = new In(Source.EMPTY, attr("price", DataType.LONG), List.of(lit(123L, DataType.LONG), lit(456L, DataType.LONG)));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(inExpr));

        assertNull("IN over LONG against INT64+DECIMAL(scale>0) must be suppressed", pushed.toFilterPredicate(schema));
    }

    public void testLongEqAgainstScaleZeroDecimalInt64IsPushed() {
        // No-regression: DECIMAL(scale=0) is exempt — unscaled equals scaled, so the raw on-disk
        // value already matches the exposed value and pushdown remains safe.
        MessageType schema = Types.buildMessage().required(INT64).as(decimalType(0, 18)).named("price").named("test");
        Expression expr = eq("price", DataType.LONG, 123L);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull("DECIMAL(scale=0) must still push like a plain integral column", fp);
        assertThat(fp.toString(), containsString("123"));
    }

    // Nullability is orthogonal to scale: IS NULL/IS NOT NULL over a LONG DECIMAL(scale>0)
    // column must still push, unlike the value comparisons above.

    public void testLongIsNullAgainstDecimalInt64IsPushed() {
        MessageType schema = Types.buildMessage().required(INT64).as(decimalType(2, 18)).named("price").named("test");
        Expression expr = new IsNull(Source.EMPTY, attr("price", DataType.LONG));

        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull("IS NULL over LONG against INT64+DECIMAL(scale>0) must still push", fp);
        assertThat(fp.toString(), containsString("price"));
    }

    // -----------------------------------------------------------------------------------
    // A Parquet UINT_32 column (physical INT32) widens to ESQL LONG
    // because unsigned 32-bit values can exceed signed int range. Pushing a longColumn
    // predicate against it makes parquet-mr reject the predicate as a declared-type
    // mismatch against the file's INT32 schema — every comparator on such a column 500s.
    // The fix dispatches on the physical primitive (buildLongPredicate / translateLongIn),
    // narrowing the literal to int when it is safely representable and skipping pushdown
    // (returning null, safe because LONG comparisons are always RECHECK) otherwise.
    // -----------------------------------------------------------------------------------

    private static MessageType uint32Schema() {
        return Types.buildMessage().required(INT32).as(LogicalTypeAnnotation.intType(32, false)).named("u32").named("test");
    }

    public void testUint32GreaterThanPushesAsIntColumn() {
        // The issue's exact reproducer: FROM <dataset> | WHERE u32 > 100000 | STATS COUNT(*).
        MessageType schema = uint32Schema();
        Expression expr = new GreaterThan(Source.EMPTY, attr("u32", DataType.LONG), lit(100_000L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull("uint32 > k must still push (as an intColumn, not a longColumn)", fp);
        assertThat(fp.toString(), containsString("u32"));
        assertThat(fp.toString(), containsString("100000"));
    }

    public void testUint32EqualsPushesAsIntColumn() {
        MessageType schema = uint32Schema();
        // A value that overflows signed int32 (matches the issue's 3,000,000,000-style example);
        // (int) 3_000_000_000L == -1_294_967_296, the raw bit pattern the file actually stores.
        long value = 3_000_000_000L;
        Expression expr = eq("u32", DataType.LONG, value);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull("uint32 == k (k > Integer.MAX_VALUE) must still push", fp);
        assertThat(fp.toString(), containsString(String.valueOf((int) value)));
    }

    public void testUint32InPushesAsIntColumn() {
        MessageType schema = uint32Schema();
        Expression inExpr = new In(
            Source.EMPTY,
            attr("u32", DataType.LONG),
            List.of(lit(100_000L, DataType.LONG), lit(3_000_000_000L, DataType.LONG))
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(inExpr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull("uint32 IN (...) must still push", fp);
        String repr = fp.toString();
        assertThat(repr, containsString("in("));
        assertThat(repr, containsString("100000"));
        assertThat(repr, containsString(String.valueOf((int) 3_000_000_000L)));
    }

    public void testUint32CombinedAndPushesAsIntColumn() {
        // Matches the issue's "combined (> AND >)" reproduction shape.
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .as(LogicalTypeAnnotation.intType(32, false))
            .named("u32")
            .required(INT32)
            .as(LogicalTypeAnnotation.intType(16, false))
            .named("u16")
            .named("test");
        Expression u32Gt = new GreaterThan(Source.EMPTY, attr("u32", DataType.LONG), lit(100_000L, DataType.LONG), null);
        Expression u16Gt = new GreaterThan(Source.EMPTY, attr("u16", DataType.INTEGER), lit(100, DataType.INTEGER), null);
        Expression and = new And(Source.EMPTY, u32Gt, u16Gt);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(and));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull("uint32 > k AND uint16 > k must still push", fp);
        String repr = fp.toString();
        assertThat(repr, containsString("u32"));
        assertThat(repr, containsString("u16"));
        assertThat(repr, containsString("and("));
    }

    public void testUint32RangePushesAsIntColumn() {
        MessageType schema = uint32Schema();
        Expression range = new Range(
            Source.EMPTY,
            attr("u32", DataType.LONG),
            lit(100_000L, DataType.LONG),
            true,
            lit(200_000L, DataType.LONG),
            true,
            ZoneOffset.UTC
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(range));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull("Range over uint32 must still push", fp);
        String repr = fp.toString();
        assertThat(repr, containsString("100000"));
        assertThat(repr, containsString("200000"));
    }

    public void testUint32LiteralAboveUnsignedRangeIsNotPushed() {
        // No 32-bit value (signed or unsigned) can ever equal a literal beyond 2^32-1; the
        // literal cannot be safely narrowed, so pushdown is skipped rather than mistranslated.
        // Correctness is preserved regardless — LONG comparators are always RECHECK.
        MessageType schema = uint32Schema();
        Expression expr = eq("u32", DataType.LONG, 0xFFFFFFFFL + 1);
        assertNull(
            "out-of-unsigned-range literal must not be pushed",
            new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema)
        );
    }

    public void testUint32NegativeLiteralIsNotPushed() {
        MessageType schema = uint32Schema();
        Expression expr = new GreaterThan(Source.EMPTY, attr("u32", DataType.LONG), lit(-5L, DataType.LONG), null);
        assertNull(
            "negative literal against an unsigned column must not be pushed",
            new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema)
        );
    }

    public void testUint32InDropsOutOfRangeLiteralButKeepsInRangeOnes() {
        // One literal is unrepresentable (dropped) but the other is in range: the narrowed IN
        // predicate must still push for the representable value rather than aborting entirely.
        MessageType schema = uint32Schema();
        Expression inExpr = new In(
            Source.EMPTY,
            attr("u32", DataType.LONG),
            List.of(lit(100_000L, DataType.LONG), lit(-1L, DataType.LONG))
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(inExpr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull("the in-range literal must still push even though -1 is dropped", fp);
        assertThat(fp.toString(), containsString("100000"));
    }

    public void testTimeMillisAnalogousInt32WidenToLongIsPushed() {
        // TIME_MILLIS is the other Parquet shape that is physical INT32 but widens to ESQL
        // LONG (ESQL has no distinct "time of day" type). Values are always small and signed,
        // so the plain signed round trip in narrowLongToPhysicalInt32 applies.
        MessageType schema = Types.buildMessage()
            .required(INT32)
            .as(LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("tod")
            .named("test");
        long millisOfDay = 3_600_000L; // 01:00:00.000
        Expression expr = eq("tod", DataType.LONG, millisOfDay);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull("TIME_MILLIS (INT32 physical, LONG ESQL type) must still push", fp);
        assertThat(fp.toString(), containsString(String.valueOf(millisOfDay)));
    }

    public void testLongEqAgainstNativeInt64ColumnIsPushedUnchanged() {
        // No-regression control: a real 64-bit LONG column (no widening) must keep pushing
        // as a longColumn exactly as before.
        MessageType schema = Types.buildMessage().required(INT64).named("counter").named("test");
        long value = 9_000_000_000L; // exceeds int32 range entirely — only valid as a real long
        Expression expr = eq("counter", DataType.LONG, value);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString(String.valueOf(value)));
    }

    public void testToFilterPredicateLongMissingPathReturnsNull() {
        // LONG now also resolves the physical primitive via resolveNestedPrimitive ;
        // a missing/unresolvable path must return null just like the DATETIME case above.
        MessageType schema = uint32Schema();
        Expression expr = eq("does_not_exist", DataType.LONG, 100_000L);
        assertNull(new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema));
    }

    // A UINT_64 column declared as (signed) LONG reads the raw bit pattern unflipped, but
    // parquet-mr still orders its stats with an UNSIGNED comparator. All ordered ops must decline
    // (signed and unsigned ordering disagree for any literal sign); only Eq/NotEq and same-sign
    // IN sets are safe and unaffected.

    private static MessageType uint64Schema() {
        return Types.buildMessage().required(INT64).as(LogicalTypeAnnotation.intType(64, false)).named("u64").named("test");
    }

    public void testUint64DeclaredLongNegativeLiteralEqualsStillPushes() {
        // Eq/NotEq only test raw-bit-pattern range membership — valid under either ordering.
        MessageType schema = uint64Schema();
        Expression expr = eq("u64", DataType.LONG, -1L);
        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("eq(u64, -1)"));
    }

    public void testUint64DeclaredLongInMixedSignIsNotPushed() {
        // A mixed-sign set straddles the sign-bit boundary and corrupts the combined min/max
        // reasoning parquet-mr's IN pruning does over the whole set.
        MessageType schema = uint64Schema();
        Expression inExpr = new In(
            Source.EMPTY,
            attr("u64", DataType.LONG),
            List.of(lit(100_000L, DataType.LONG), lit(-1L, DataType.LONG))
        );
        assertNull(
            "a mixed-sign IN set against a declared-LONG uint64 column must not be pushed",
            new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema)
        );
    }

    public void testUint64DeclaredLongInAllNegativeStillPushes() {
        // All-negative (same-sign) literals don't straddle the boundary, so the combined min/max
        // is still exact and the IN set can push normally.
        MessageType schema = uint64Schema();
        Expression inExpr = new In(Source.EMPTY, attr("u64", DataType.LONG), List.of(lit(-1L, DataType.LONG), lit(-2L, DataType.LONG)));
        FilterPredicate fp = new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("in(u64"));
    }

    // -----------------------------------------------------------------------------------
    // Nested STRUCT pushdown — dotted column names (e.g. event.action) flow through the
    // same FilterPredicate translation as top-level names. resolveNestedPrimitive walks
    // the file schema; ParquetFilterColumns mints a ColumnPath from those segments, not
    // from FilterApi.fromDotString (which would split a leaf named "event.action").
    // Assert the segment array, not toString(): both ["event.action"] and ["event","action"]
    // print as "event.action". A literal top-level field named "event.action" wins over
    // nested event.action.
    // -----------------------------------------------------------------------------------
    // Nested STRUCT type-shape helpers: each builds a single event-group schema with the
    // requested leaf primitive and logical-type annotation.

    private static MessageType nestedTimestamp(LogicalTypeAnnotation.TimeUnit unit) {
        return Types.buildMessage().requiredGroup().required(INT64).as(timestampType(true, unit)).named("ts").named("event").named("test");
    }

    private static MessageType nestedDate() {
        return Types.buildMessage().requiredGroup().required(INT32).as(dateType()).named("d").named("event").named("test");
    }

    private static MessageType nestedKeyword() {
        return Types.buildMessage()
            .requiredGroup()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("action")
            .named("event")
            .named("test");
    }

    public void testToFilterPredicateNestedTimestampMillis() {
        MessageType schema = nestedTimestamp(LogicalTypeAnnotation.TimeUnit.MILLIS);
        long millis = 1700000000000L;
        Expression expr = eq("event.ts", DataType.DATETIME, millis);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(expr));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        String repr = fp.toString();
        assertThat(repr, containsString("event.ts"));
        assertThat(repr, containsString(String.valueOf(millis)));
    }

    public void testToFilterPredicateNestedTimestampMicros() {
        MessageType schema = nestedTimestamp(LogicalTypeAnnotation.TimeUnit.MICROS);
        long millis = 1700000000000L;
        Expression expr = eq("event.ts", DataType.DATETIME, millis);

        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("event.ts"));
        assertThat(fp.toString(), containsString(String.valueOf(millis * 1000)));
    }

    public void testToFilterPredicateNestedTimestampNanos() {
        MessageType schema = nestedTimestamp(LogicalTypeAnnotation.TimeUnit.NANOS);
        long millis = 1700000000000L;
        Expression expr = eq("event.ts", DataType.DATETIME, millis);

        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("event.ts"));
        assertThat(fp.toString(), containsString(String.valueOf(millis * 1_000_000L)));
    }

    public void testToFilterPredicateNestedDate() {
        MessageType schema = nestedDate();
        long millis = 86400000L * 19723;
        int expectedDays = (int) (millis / ParquetPushedExpressions.MILLIS_PER_DAY);
        Expression expr = eq("event.d", DataType.DATETIME, millis);

        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("event.d"));
        assertThat(fp.toString(), containsString(String.valueOf(expectedDays)));
    }

    public void testToFilterPredicateNestedKeyword() {
        MessageType schema = nestedKeyword();
        Expression expr = eq("event.action", DataType.KEYWORD, new BytesRef("login"));

        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        // Nested struct event.action is the path ["event","action"]. toString() also prints
        // "event.action", so it cannot distinguish this from a one-segment leaf named "event.action".
        assertArrayEquals(new String[] { "event", "action" }, columnPath(fp));
        assertEquals(Operators.BinaryColumn.class, firstColumn(fp).getClass());
    }

    public void testToFilterPredicateNestedLongRange() {
        MessageType schema = Types.buildMessage().requiredGroup().required(INT64).named("id").named("event").named("test");
        Expression range = new Range(
            Source.EMPTY,
            attr("event.id", DataType.LONG),
            lit(10L, DataType.LONG),
            true,
            lit(99L, DataType.LONG),
            true,
            ZoneOffset.UTC
        );

        FilterPredicate fp = new ParquetPushedExpressions(List.of(range)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("event.id"));
    }

    public void testToFilterPredicateNestedDoubleSkippedForNonDouble() {
        // Nested physical INT64+DECIMAL is read as ESQL DOUBLE but parquet-mr rejects a
        // doubleColumn predicate against an INT64 — must skip pushdown, mirror of top-level
        // testDoubleEqAgainstDecimalInt64IsNotPushed.
        MessageType schema = Types.buildMessage()
            .requiredGroup()
            .required(INT64)
            .as(decimalType(2, 18))
            .named("price")
            .named("event")
            .named("test");
        Expression expr = eq("event.price", DataType.DOUBLE, 100.0);
        assertNull(new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema));
    }

    public void testToFilterPredicateNestedDoublePushed() {
        // Native DOUBLE under a struct must keep going through pushdown unchanged.
        MessageType schema = Types.buildMessage().requiredGroup().required(DOUBLE).named("score").named("event").named("test");
        Expression expr = eq("event.score", DataType.DOUBLE, 0.5);

        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("event.score"));
    }

    public void testToFilterPredicateNestedIsNull() {
        MessageType schema = nestedKeyword();
        Expression expr = new IsNull(Source.EMPTY, attr("event.action", DataType.KEYWORD));

        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        // IsNull lowers to eq(col, null). The dotted name must still appear.
        assertThat(fp.toString(), containsString("event.action"));
        assertThat(fp.toString(), containsString("null"));
    }

    public void testToFilterPredicateNestedIsNotNull() {
        MessageType schema = nestedKeyword();
        Expression expr = new IsNotNull(Source.EMPTY, attr("event.action", DataType.KEYWORD));

        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("event.action"));
    }

    public void testToFilterPredicateNestedInList() {
        MessageType schema = nestedKeyword();
        Expression inExpr = new In(
            Source.EMPTY,
            attr("event.action", DataType.KEYWORD),
            List.of(lit(new BytesRef("login"), DataType.KEYWORD), lit(new BytesRef("logout"), DataType.KEYWORD))
        );

        FilterPredicate fp = new ParquetPushedExpressions(List.of(inExpr)).toFilterPredicate(schema);
        assertNotNull(fp);
        String repr = fp.toString();
        assertThat(repr, containsString("in("));
        assertThat(repr, containsString("event.action"));
    }

    public void testToFilterPredicateNestedAnd() {
        // Two conjuncts sharing the same parent path AND one top-level conjunct — verifies
        // the dotted path resolves correctly per-leaf, alongside an exact top-level name.
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .named("id")
            .requiredGroup()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("action")
            .required(INT64)
            .named("ts")
            .named("event")
            .named("test");

        Expression action = eq("event.action", DataType.KEYWORD, new BytesRef("login"));
        Expression ts = new GreaterThan(Source.EMPTY, attr("event.ts", DataType.LONG), lit(0L, DataType.LONG), null);
        Expression id = eq("id", DataType.LONG, 1L);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(action, ts, id));

        FilterPredicate fp = pushed.toFilterPredicate(schema);
        assertNotNull(fp);
        String repr = fp.toString();
        assertThat(repr, containsString("event.action"));
        assertThat(repr, containsString("event.ts"));
        assertThat(repr, containsString("id"));
    }

    public void testToFilterPredicateNestedOrAndNot() {
        MessageType schema = nestedKeyword();
        Expression eq1 = eq("event.action", DataType.KEYWORD, new BytesRef("login"));
        Expression eq2 = eq("event.action", DataType.KEYWORD, new BytesRef("logout"));
        Expression or = new Or(Source.EMPTY, eq1, eq2);
        Expression notEq = new Not(
            Source.EMPTY,
            new NotEquals(Source.EMPTY, attr("event.action", DataType.KEYWORD), lit(new BytesRef("admin"), DataType.KEYWORD), null)
        );
        Expression and = new And(Source.EMPTY, or, notEq);

        FilterPredicate fp = new ParquetPushedExpressions(List.of(and)).toFilterPredicate(schema);
        assertNotNull(fp);
        String repr = fp.toString();
        // The dotted name appears on every leaf; verify And/Or/Not nesting all preserve it.
        assertThat(repr, containsString("event.action"));
        assertThat(repr, containsString("and("));
        assertThat(repr, containsString("or("));
        assertThat(repr, containsString("not("));
    }

    public void testToFilterPredicateNestedDeepPath() {
        // Four-level path a.b.c.d — verifies the walker does not stop after the first dot.
        MessageType schema = Types.buildMessage()
            .requiredGroup()
            .requiredGroup()
            .requiredGroup()
            .required(INT64)
            .named("d")
            .named("c")
            .named("b")
            .named("a")
            .named("test");
        Expression expr = eq("a.b.c.d", DataType.LONG, 42L);

        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertArrayEquals(new String[] { "a", "b", "c", "d" }, columnPath(fp));
        assertThat(fp.toString(), containsString("42"));
    }

    public void testToFilterPredicateNestedPathMissingReturnsNull() {
        // Schema has event.ts (DATETIME), but predicate references event.does_not_exist; the
        // DATETIME path resolves the leaf via resolveNestedPrimitive and returns null when
        // missing. KEYWORD/INT predicates bypass schema resolution and forward the dotted name
        // straight to FilterApi.binaryColumn — parquet-mr's RowGroupFilter tolerates unknown
        // columns at filter time, so they are not the right shape for testing the resolver.
        // DATETIME exercises the resolver because it has to map epoch millis to the correct
        // physical encoding. LONG also resolves via resolveNestedPrimitive since
        // ParquetPushedExpressions.buildLongPredicate — // testToFilterPredicateLongMissingPathReturnsNull below for that case.
        MessageType schema = nestedTimestamp(LogicalTypeAnnotation.TimeUnit.MILLIS);
        Expression expr = eq("event.does_not_exist", DataType.DATETIME, 1700000000000L);
        assertNull(new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema));
    }

    public void testToFilterPredicateNestedPathLandsOnGroupReturnsNull() {
        // The name resolves to an intermediate group ("event") rather than a primitive leaf
        // — for DATETIME (which routes through resolveNestedPrimitive), the translator must
        // return null since pushdown is meaningless against a group.
        MessageType schema = nestedTimestamp(LogicalTypeAnnotation.TimeUnit.MILLIS);
        Expression expr = eq("event", DataType.DATETIME, 1700000000000L);
        assertNull(new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema));
    }

    public void testToFilterPredicateLiteralDottedNameWinsOverPath() {
        // Schema has BOTH a literal top-level "event.action" and a nested struct event.action.
        // Preserved by resolveNestedPrimitive: the literal wins —
        // the predicate type-shape is decided from the literal's primitive (BINARY here), not
        // from the nested INT64 "event.action" leaf.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("event.action")
            .requiredGroup()
            .required(INT64)
            .named("action")
            .named("event")
            .named("test");

        // KEYWORD predicate succeeds because the literal field's primitive is BINARY.
        Expression keywordEq = eq("event.action", DataType.KEYWORD, new BytesRef("login"));
        FilterPredicate keywordPred = new ParquetPushedExpressions(List.of(keywordEq)).toFilterPredicate(schema);
        assertNotNull("literal BINARY 'event.action' wins → KEYWORD pushdown valid", keywordPred);
        // The predicate must target the one-segment leaf, not the nested INT64 event.action.
        // FilterApi.binaryColumn("event.action") splits on '.' and would miss this leaf.
        assertArrayEquals(new String[] { "event.action" }, columnPath(keywordPred));
        assertEquals(Operators.BinaryColumn.class, firstColumn(keywordPred).getClass());
    }

    public void testLiteralDottedNameEqIsOneSegmentPath() {
        // Flat parquet leaf whose name contains a dot. ES|QL writes this as source.ip (quotes
        // optional — the parser joins `source.ip` and source.ip to the same name). The pushed
        // ColumnPath must be one segment or RowGroupFilter looks for nested source → ip and
        // drops every row group.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("source.ip")
            .named("test");
        FilterPredicate fp = predicateFor(schema, eq("source.ip", DataType.KEYWORD, new BytesRef("188.166.20.77")));
        assertNotNull(fp);
        assertArrayEquals(new String[] { "source.ip" }, columnPath(fp));
        assertEquals(Operators.BinaryColumn.class, firstColumn(fp).getClass());
    }

    public void testLiteralDottedNameInAndRangeAndStartsWithAreOneSegmentPath() {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("source.ip")
            .required(INT32)
            .named("destination.port")
            .named("test");

        FilterPredicate inPred = predicateFor(
            schema,
            new In(
                Source.EMPTY,
                attr("source.ip", DataType.KEYWORD),
                List.of(lit(new BytesRef("188.166.20.77"), DataType.KEYWORD), lit(new BytesRef("1.2.3.4"), DataType.KEYWORD))
            )
        );
        assertNotNull(inPred);
        assertArrayEquals(new String[] { "source.ip" }, columnPath(inPred));
        assertEquals(Operators.BinaryColumn.class, firstColumn(inPred).getClass());

        FilterPredicate rangePred = predicateFor(
            schema,
            new Range(
                Source.EMPTY,
                attr("destination.port", DataType.INTEGER),
                lit(442, DataType.INTEGER),
                false,
                lit(444, DataType.INTEGER),
                false,
                ZoneOffset.UTC
            )
        );
        assertNotNull(rangePred);
        assertArrayEquals(new String[] { "destination.port" }, columnPath(rangePred));
        assertEquals(Operators.IntColumn.class, firstColumn(rangePred).getClass());

        FilterPredicate startsPred = predicateFor(
            schema,
            new StartsWith(Source.EMPTY, attr("source.ip", DataType.KEYWORD), lit(new BytesRef("188."), DataType.KEYWORD))
        );
        assertNotNull(startsPred);
        assertArrayEquals(new String[] { "source.ip" }, columnPath(startsPred));
        assertEquals(Operators.BinaryColumn.class, firstColumn(startsPred).getClass());
    }

    public void testResolveNestedPrimitiveLiteralWinsOverPath() {
        // Directly assert the helper's literal-over-path contract.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("event.action")
            .requiredGroup()
            .required(INT64)
            .named("action")
            .named("event")
            .named("test");

        PrimitiveType resolved = ParquetPushedExpressions.resolveNestedPrimitive(schema, "event.action");
        assertNotNull(resolved);
        assertEquals(PrimitiveType.PrimitiveTypeName.BINARY, resolved.getPrimitiveTypeName());
    }

    public void testResolveNestedPrimitiveDottedPathFallback() {
        MessageType schema = nestedKeyword();
        PrimitiveType resolved = ParquetPushedExpressions.resolveNestedPrimitive(schema, "event.action");
        assertNotNull(resolved);
        assertEquals(PrimitiveType.PrimitiveTypeName.BINARY, resolved.getPrimitiveTypeName());
    }

    public void testResolveNestedPrimitiveMissingPathReturnsNull() {
        MessageType schema = nestedKeyword();
        assertNull(ParquetPushedExpressions.resolveNestedPrimitive(schema, "event.nope"));
        assertNull(ParquetPushedExpressions.resolveNestedPrimitive(schema, "nope"));
        assertNull(ParquetPushedExpressions.resolveNestedPrimitive(schema, "nope.also.missing"));
    }

    public void testResolveNestedPrimitiveLandsOnGroupReturnsNull() {
        // "event" alone resolves to a GroupType, not a primitive — helper returns null.
        MessageType schema = nestedKeyword();
        assertNull(ParquetPushedExpressions.resolveNestedPrimitive(schema, "event"));
    }

    public void testResolveNestedPrimitiveRepeatedLeafReturnsNull() {
        MessageType schema = new MessageType("test", Types.repeated(INT32).named("Int32_list"));
        assertNull(ParquetPushedExpressions.resolveNestedPrimitive(schema, "Int32_list"));
    }

    public void testResolveNestedPrimitiveRepeatedAncestorReturnsNull() {
        // Leaf may be OPTIONAL; parquet-mr still refuses the path because maxRepLevel > 0.
        MessageType schema = Types.buildMessage()
            .repeatedGroup()
            .optional(DOUBLE)
            .named("lat")
            .optional(DOUBLE)
            .named("lon")
            .named("addr")
            .named("test");
        assertNull(ParquetPushedExpressions.resolveNestedPrimitive(schema, "addr.lat"));
    }

    // Field names with dots below a struct, the OTel attributes layout.

    private static MessageType dottedAttributes() {
        return Types.buildMessage()
            .optionalGroup()
            .optional(BINARY)
            .as(stringType())
            .named("http.request.method")
            .optional(INT32)
            .named("http.response.status_code")
            .named("attributes")
            .named("test");
    }

    public void testDottedLeafUnderStructEqInAndRangePush() {
        MessageType schema = dottedAttributes();
        String[] method = { "attributes", "http.request.method" };
        Attribute methodAttr = attr("attributes.http.request.method", DataType.KEYWORD);

        FilterPredicate eqPred = predicateFor(schema, eq("attributes.http.request.method", DataType.KEYWORD, new BytesRef("GET")));
        assertArrayEquals(method, columnPath(eqPred));
        assertEquals(Operators.BinaryColumn.class, firstColumn(eqPred).getClass());

        FilterPredicate inPred = predicateFor(
            schema,
            new In(
                Source.EMPTY,
                methodAttr,
                List.of(lit(new BytesRef("GET"), DataType.KEYWORD), lit(new BytesRef("PUT"), DataType.KEYWORD))
            )
        );
        assertArrayEquals(method, columnPath(inPred));

        FilterPredicate rangePred = predicateFor(
            schema,
            new Range(
                Source.EMPTY,
                attr("attributes.http.response.status_code", DataType.INTEGER),
                lit(200, DataType.INTEGER),
                true,
                lit(299, DataType.INTEGER),
                true,
                ZoneOffset.UTC
            )
        );
        assertArrayEquals(new String[] { "attributes", "http.response.status_code" }, columnPath(rangePred));
        assertEquals(Operators.IntColumn.class, firstColumn(rangePred).getClass());

        assertArrayEquals(method, ParquetPushedExpressions.resolveUnambiguousFlatPath(schema, "attributes.http.request.method"));
    }

    public void testDottedFieldNamesAtAnyDepth() {
        MessageType dottedMiddle = Types.buildMessage()
            .requiredGroup()
            .requiredGroup()
            .required(INT32)
            .named("d")
            .named("b.c")
            .named("a")
            .named("test");
        assertArrayEquals(new String[] { "a", "b.c", "d" }, ParquetPushedExpressions.resolveColumnPath(dottedMiddle, "a.b.c.d"));

        MessageType dottedLeaf = Types.buildMessage()
            .requiredGroup()
            .requiredGroup()
            .required(INT32)
            .named("c.d")
            .named("b")
            .named("a")
            .named("test");
        assertArrayEquals(new String[] { "a", "b", "c.d" }, ParquetPushedExpressions.resolveColumnPath(dottedLeaf, "a.b.c.d"));
    }

    public void testStructNamedLikeAColumnDoesNotHideIt() {
        // a.b.c is the leaf b -> c; the struct "b.c" holds a.b.c.d. The flattener names columns, never structs.
        MessageType schema = Types.buildMessage()
            .requiredGroup()
            .requiredGroup()
            .required(INT32)
            .named("d")
            .named("b.c")
            .requiredGroup()
            .required(INT64)
            .named("c")
            .named("b")
            .named("a")
            .named("test");
        assertArrayEquals(new String[] { "a", "b", "c" }, ParquetPushedExpressions.resolveColumnPath(schema, "a.b.c"));
        assertArrayEquals(new String[] { "a", "b.c", "d" }, ParquetPushedExpressions.resolveColumnPath(schema, "a.b.c.d"));
    }

    public void testAmbiguousDottedLeafUnderStructLiteralWins() {
        // s holds both "x.y" and x -> y: the literal wins whatever the field order; pruning declines.
        Type literal = Types.required(INT32).named("x.y");
        Type nested = Types.requiredGroup().required(INT64).named("y").named("x");
        for (List<Type> fields : List.of(List.of(literal, nested), List.of(nested, literal))) {
            MessageType schema = new MessageType("test", Types.requiredGroup().addFields(fields.toArray(Type[]::new)).named("s"));
            assertArrayEquals(new String[] { "s", "x.y" }, ParquetPushedExpressions.resolveColumnPath(schema, "s.x.y"));
            assertEquals(INT32, ParquetPushedExpressions.resolveNestedPrimitive(schema, "s.x.y").getPrimitiveTypeName());
            assertNull(ParquetPushedExpressions.resolveUnambiguousFlatPath(schema, "s.x.y"));
        }
    }

    public void testDottedLeafBelowRepeatedOrListDeclines() {
        MessageType repeated = Types.buildMessage()
            .repeatedGroup()
            .optional(BINARY)
            .as(stringType())
            .named("http.request.method")
            .named("attributes")
            .named("test");
        Expression eqGet = eq("attributes.http.request.method", DataType.KEYWORD, new BytesRef("GET"));
        assertNull(ParquetPushedExpressions.resolveNestedPrimitive(repeated, "attributes.http.request.method"));
        assertNull(new ParquetPushedExpressions(List.of(eqGet)).toFilterPredicate(repeated));

        MessageType listOfStructs = Types.buildMessage()
            .optionalGroup()
            .optionalList()
            .optionalGroupElement()
            .optional(BINARY)
            .as(stringType())
            .named("http.request.method")
            .named("events")
            .named("attributes")
            .named("test");
        assertNull(ParquetPushedExpressions.resolveColumnPath(listOfStructs, "attributes.events.http.request.method"));
    }

    // --- helpers ---

    // List / repeated leaves must NOT push : a 3-level LIST attribute is a
    // group; a 2-level repeated leaf is a primitive that parquet-mr still rejects. Both decline
    // so the MV-safe evaluator answers.

    private static MessageType intListSchema() {
        return new MessageType("test", Types.optionalList().optionalElement(INT32).named("ints"));
    }

    private static MessageType stringListSchema() {
        return new MessageType("test", Types.optionalList().optionalElement(BINARY).as(LogicalTypeAnnotation.stringType()).named("tags"));
    }

    private static MessageType repeatedIntSchema() {
        return new MessageType("test", Types.repeated(INT32).named("Int32_list"));
    }

    private static MessageType repeatedStringSchema() {
        return new MessageType("test", Types.repeated(BINARY).as(LogicalTypeAnnotation.stringType()).named("String_list"));
    }

    public void testTopLevelListIsNotNullDeclines() {
        Expression expr = new IsNotNull(Source.EMPTY, attr("ints", DataType.INTEGER));
        assertNull(new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(intListSchema()));
    }

    public void testTopLevelStringListIsNotNullDeclines() {
        Expression expr = new IsNotNull(Source.EMPTY, attr("tags", DataType.KEYWORD));
        assertNull(new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(stringListSchema()));
    }

    public void testRepeatedPrimitiveIsNullDeclines() {
        Expression expr = new IsNull(Source.EMPTY, attr("Int32_list", DataType.INTEGER));
        assertNull(new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(repeatedIntSchema()));
    }

    public void testRepeatedPrimitiveIsNotNullDeclines() {
        Expression expr = new IsNotNull(Source.EMPTY, attr("Int32_list", DataType.INTEGER));
        assertNull(new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(repeatedIntSchema()));
    }

    public void testRepeatedPrimitiveEqualsDeclines() {
        assertNull(new ParquetPushedExpressions(List.of(eq("Int32_list", DataType.INTEGER, 4))).toFilterPredicate(repeatedIntSchema()));
    }

    public void testRepeatedStringIsNullDeclines() {
        Expression expr = new IsNull(Source.EMPTY, attr("String_list", DataType.KEYWORD));
        assertNull(new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(repeatedStringSchema()));
    }

    public void testRepeatedStringIsNotNullDeclines() {
        Expression expr = new IsNotNull(Source.EMPTY, attr("String_list", DataType.KEYWORD));
        assertNull(new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(repeatedStringSchema()));
    }

    public void testRepeatedStringEqualsDeclines() {
        assertNull(
            new ParquetPushedExpressions(List.of(eq("String_list", DataType.KEYWORD, new BytesRef("x")))).toFilterPredicate(
                repeatedStringSchema()
            )
        );
    }

    public void testFlatColumnStillPushesControl() {
        // The list guard must not regress flat columns: a plain INT32 still pushes.
        MessageType schema = new MessageType("test", Types.optional(INT32).named("flat"));
        Expression expr = new IsNotNull(Source.EMPTY, attr("flat", DataType.INTEGER));
        FilterPredicate fp = new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
        assertNotNull(fp);
        assertThat(fp.toString(), containsString("flat"));
    }

    // --- multivalue comparison functions: each must build the SAME predicate as its scalar sibling ---
    // Asserting against the sibling rather than against a literal string is what makes these fail if an arm is
    // removed or returns null: the sibling's predicate is non-null by construction, so "no predicate" cannot pass.

    public void testMvContainsBuildsTheEqualsPredicate() {
        MessageType schema = Types.buildMessage().required(INT64).named("id").named("test");
        FilterPredicate sibling = predicateFor(schema, eq("id", DataType.LONG, 7L));
        FilterPredicate mv = predicateFor(schema, new MvContains(Source.EMPTY, attr("id", DataType.LONG), lit(7L, DataType.LONG)));
        assertNotNull("mv_contains must build a predicate", mv);
        assertEquals(sibling.toString(), mv.toString());
    }

    public void testMvIntersectsBuildsTheInPredicate() {
        MessageType schema = Types.buildMessage().required(INT64).named("id").named("test");
        Expression in = new In(Source.EMPTY, attr("id", DataType.LONG), List.of(lit(7L, DataType.LONG), lit(9L, DataType.LONG)));
        FilterPredicate sibling = predicateFor(schema, in);
        Literal set = new Literal(Source.EMPTY, List.of(7L, 9L), DataType.LONG);
        FilterPredicate mv = predicateFor(schema, new MvIntersects(Source.EMPTY, attr("id", DataType.LONG), set));
        assertNotNull("mv_intersects must build a predicate", mv);
        assertEquals(sibling.toString(), mv.toString());
    }

    public void testMvInRangeBuildsTheRangePredicate() {
        MessageType schema = Types.buildMessage().required(INT64).named("id").named("test");
        Expression range = new Range(
            Source.EMPTY,
            attr("id", DataType.LONG),
            lit(3L, DataType.LONG),
            true,
            lit(8L, DataType.LONG),
            true,
            ZoneOffset.UTC
        );
        FilterPredicate sibling = predicateFor(schema, range);
        FilterPredicate mv = predicateFor(
            schema,
            new MvInRange(Source.EMPTY, attr("id", DataType.LONG), lit(3L, DataType.LONG), lit(8L, DataType.LONG))
        );
        assertNotNull("mv_in_range must build a predicate", mv);
        assertEquals(sibling.toString(), mv.toString());
    }

    public void testMvGreaterBuildsTheInclusiveLowerBound() {
        MessageType schema = Types.buildMessage().required(INT64).named("id").named("test");
        FilterPredicate sibling = predicateFor(
            schema,
            new GreaterThanOrEqual(Source.EMPTY, attr("id", DataType.LONG), lit(5L, DataType.LONG), null)
        );
        FilterPredicate mv = predicateFor(schema, new MvGreater(Source.EMPTY, attr("id", DataType.LONG), lit(5L, DataType.LONG)));
        assertNotNull("mv_greater must build a predicate", mv);
        assertEquals("the bound is pushed inclusive, a superset of the strict default", sibling.toString(), mv.toString());
    }

    public void testMvLessBuildsTheInclusiveUpperBound() {
        MessageType schema = Types.buildMessage().required(INT64).named("id").named("test");
        FilterPredicate sibling = predicateFor(
            schema,
            new LessThanOrEqual(Source.EMPTY, attr("id", DataType.LONG), lit(5L, DataType.LONG), null)
        );
        FilterPredicate mv = predicateFor(schema, new MvLess(Source.EMPTY, attr("id", DataType.LONG), lit(5L, DataType.LONG)));
        assertNotNull("mv_less must build a predicate", mv);
        assertEquals(sibling.toString(), mv.toString());
    }

    // --- multivalue forms over temporal columns: the shape a time filter translates into ---
    // The arms above all run over a bare INT64, which reaches buildLongPredicate. A time range reaches
    // buildDatetimePredicate or buildDateNanosPredicate instead, and those rescale the bound to the column's
    // unit. Asserting against the scalar sibling keeps the rescaling honest without restating its arithmetic.

    public void testMvInRangeOverDatetimeBuildsTheRangePredicate() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
            .named("@timestamp")
            .named("test");

        long from = 1_700_000_000_000L;
        long to = 1_700_000_600_000L;
        FilterPredicate sibling = predicateFor(
            schema,
            new Range(
                Source.EMPTY,
                attr("@timestamp", DataType.DATETIME),
                lit(from, DataType.DATETIME),
                true,
                lit(to, DataType.DATETIME),
                true,
                ZoneOffset.UTC
            )
        );
        FilterPredicate mv = predicateFor(
            schema,
            new MvInRange(Source.EMPTY, attr("@timestamp", DataType.DATETIME), lit(from, DataType.DATETIME), lit(to, DataType.DATETIME))
        );
        assertNotNull("mv_in_range over a datetime column must build a predicate", mv);
        assertEquals(sibling.toString(), mv.toString());
    }

    public void testMvInRangeOverDateNanosBuildsTheRangePredicate() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("@timestamp")
            .named("test");

        long from = 1_700_000_000_123_456_789L;
        long to = 1_700_000_600_987_654_321L;
        FilterPredicate sibling = predicateFor(
            schema,
            new Range(
                Source.EMPTY,
                attr("@timestamp", DataType.DATE_NANOS),
                lit(from, DataType.DATE_NANOS),
                true,
                lit(to, DataType.DATE_NANOS),
                true,
                ZoneOffset.UTC
            )
        );
        FilterPredicate mv = predicateFor(
            schema,
            new MvInRange(
                Source.EMPTY,
                attr("@timestamp", DataType.DATE_NANOS),
                lit(from, DataType.DATE_NANOS),
                lit(to, DataType.DATE_NANOS)
            )
        );
        assertNotNull("mv_in_range over a date_nanos column must build a predicate", mv);
        assertEquals(sibling.toString(), mv.toString());
    }

    public void testMvInRangeOverDateNanosOnMicrosColumnRoundsOutward() {
        // Neither bound is a whole microsecond, so both rescale. The pushed range is RECHECK, so it must widen
        // outward — the sibling range already does, and an mv_ arm that rounded inward would drop boundary rows.
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("@timestamp")
            .named("test");

        long from = 1_700_000_000_123_456_789L;
        long to = 1_700_000_600_987_654_321L;
        FilterPredicate sibling = predicateFor(
            schema,
            new Range(
                Source.EMPTY,
                attr("@timestamp", DataType.DATE_NANOS),
                lit(from, DataType.DATE_NANOS),
                true,
                lit(to, DataType.DATE_NANOS),
                true,
                ZoneOffset.UTC
            )
        );
        FilterPredicate mv = predicateFor(
            schema,
            new MvInRange(
                Source.EMPTY,
                attr("@timestamp", DataType.DATE_NANOS),
                lit(from, DataType.DATE_NANOS),
                lit(to, DataType.DATE_NANOS)
            )
        );
        assertNotNull("mv_in_range over a rescaled date_nanos column must build a predicate", mv);
        assertEquals(sibling.toString(), mv.toString());
    }

    public void testMvGreaterAndMvLessOverDateNanosOnMicrosColumnMatchTheirSiblings() {
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("@timestamp")
            .named("test");

        long bound = 1_700_000_000_123_456_789L; // not a whole microsecond: the rescale has to round
        FilterPredicate gteSibling = predicateFor(
            schema,
            new GreaterThanOrEqual(Source.EMPTY, attr("@timestamp", DataType.DATE_NANOS), lit(bound, DataType.DATE_NANOS), null)
        );
        FilterPredicate greater = predicateFor(
            schema,
            new MvGreater(Source.EMPTY, attr("@timestamp", DataType.DATE_NANOS), lit(bound, DataType.DATE_NANOS))
        );
        assertNotNull("mv_greater over a date_nanos column must build a predicate", greater);
        assertEquals(gteSibling.toString(), greater.toString());

        FilterPredicate lteSibling = predicateFor(
            schema,
            new LessThanOrEqual(Source.EMPTY, attr("@timestamp", DataType.DATE_NANOS), lit(bound, DataType.DATE_NANOS), null)
        );
        FilterPredicate less = predicateFor(
            schema,
            new MvLess(Source.EMPTY, attr("@timestamp", DataType.DATE_NANOS), lit(bound, DataType.DATE_NANOS))
        );
        assertNotNull("mv_less over a date_nanos column must build a predicate", less);
        assertEquals(lteSibling.toString(), less.toString());
    }

    public void testMvContainsOverDateNanosOnMicrosColumnDeclinesWhenNotDivisible() {
        // Equality on a nanos literal that no microsecond equals exactly: the sibling declines rather than
        // rounding, and the mv_ arm must make the same call — a rounded equality would match the wrong rows.
        MessageType schema = Types.buildMessage()
            .required(INT64)
            .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("@timestamp")
            .named("test");

        long nanos = 1_700_000_000_123_456_789L;
        assertNull(predicateFor(schema, eq("@timestamp", DataType.DATE_NANOS, nanos)));
        assertNull(
            predicateFor(schema, new MvContains(Source.EMPTY, attr("@timestamp", DataType.DATE_NANOS), lit(nanos, DataType.DATE_NANOS)))
        );
    }

    public void testNotOverMvContainsBuildsNoPredicate() {
        MessageType schema = Types.buildMessage().required(INT64).named("id").named("test");
        Expression negated = new Not(Source.EMPTY, new MvContains(Source.EMPTY, attr("id", DataType.LONG), lit(7L, DataType.LONG)));
        assertNull("a superset under NOT is an under-match, and a pruned row group has no safety net", predicateFor(schema, negated));
    }

    public void testListValuedMvContainsBuildsNoPredicate() {
        MessageType schema = Types.buildMessage().required(INT64).named("id").named("test");
        Literal list = new Literal(Source.EMPTY, List.of(7L, 9L), DataType.LONG);
        assertNull(predicateFor(schema, new MvContains(Source.EMPTY, attr("id", DataType.LONG), list)));
    }

    public void testMvContainsOverAListColumnBuildsNoPredicate() {
        // resolveNestedPrimitive declines a group, so no statistics predicate is minted over a LIST column.
        assertNull(
            predicateFor(
                stringListSchema(),
                new MvContains(Source.EMPTY, attr("tags", DataType.KEYWORD), lit(new BytesRef("a"), DataType.KEYWORD))
            )
        );
    }

    public void testMvFormsAreCollectedAsPredicateColumns() {
        // predicateColumnNames drives the dictionary and bloom pre-warm and the per-column materialization
        // accounting, not only the row evaluator. Being unevaluable row-by-row does not make a column not a
        // predicate column, and an mv_-only push is the first shape where the two differ.
        assertEquals(
            Set.of("id"),
            new ParquetPushedExpressions(List.of(new MvContains(Source.EMPTY, attr("id", DataType.LONG), lit(7L, DataType.LONG))))
                .predicateColumnNames()
        );
        assertEquals(
            Set.of("id"),
            new ParquetPushedExpressions(
                List.of(new MvInRange(Source.EMPTY, attr("id", DataType.LONG), lit(1L, DataType.LONG), lit(9L, DataType.LONG)))
            ).predicateColumnNames()
        );
        assertEquals(
            Set.of("id"),
            new ParquetPushedExpressions(List.of(new MvGreater(Source.EMPTY, attr("id", DataType.LONG), lit(1L, DataType.LONG))))
                .predicateColumnNames()
        );
    }

    public void testMvInRangeBuildsNoPredicateWhenOneBoundDeclines() {
        // translateRange's contract: if either bound cannot be built, the whole range declines rather than
        // pushing the half that could.
        MessageType schema = stringListSchema();
        assertNull(
            predicateFor(
                schema,
                new MvInRange(
                    Source.EMPTY,
                    attr("tags", DataType.KEYWORD),
                    lit(new BytesRef("a"), DataType.KEYWORD),
                    lit(new BytesRef("b"), DataType.KEYWORD)
                )
            )
        );
    }

    /**
     * A prefix-bearing {@code mv_like} / {@code mv_rlike} has no statistics form; the range it implies
     * ({@link PatternPrefixBound}, pushed beside it) builds a two-sided bound over a non-repeated BINARY leaf, with the
     * exclusive upper pushed inclusive as for every {@code mv_in_range}. The pattern itself is NO, so beside it the
     * pushed predicate is the bound alone.
     */
    public void testImpliedPatternPrefixRangeBuildsATwoSidedRangeOnABinaryLeaf() {
        MessageType schema = Types.buildMessage().required(BINARY).as(stringType()).named("region").named("test");
        Attribute region = attr("region", DataType.KEYWORD);
        FilterPredicate expected = FilterApi.and(
            FilterApi.gtEq(FilterApi.binaryColumn("region"), Binary.fromConstantByteArray("abc".getBytes(StandardCharsets.UTF_8))),
            FilterApi.ltEq(FilterApi.binaryColumn("region"), Binary.fromConstantByteArray("abd".getBytes(StandardCharsets.UTF_8)))
        );
        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();
        for (Expression pattern : List.of(
            new MvLike(Source.EMPTY, region, lit(new BytesRef("abc*xyz"), DataType.KEYWORD)),
            new MvRLike(Source.EMPTY, region, lit(new BytesRef("abc.*xyz"), DataType.KEYWORD))
        )) {
            MvInRange bound = PatternPrefixBound.of(pattern);
            assertNotNull(pattern + " has a prefix", bound);
            assertEquals(FilterPushdownSupport.Pushability.RECHECK, support.canPush(bound));
            assertEquals(FilterPushdownSupport.Pushability.NO, support.canPush(pattern));
            assertEquals(expected.toString(), predicateFor(schema, bound).toString());
            assertEquals(expected.toString(), new ParquetPushedExpressions(List.of(bound, pattern)).toFilterPredicate(schema).toString());
        }
    }

    /**
     * A {@code BINARY DECIMAL} infers as {@code double}; declared {@code keyword} it reads {@code "12.34"} while its
     * statistics hold the unscaled integer bytes. No keyword bound compares against those, the implied range included.
     */
    public void testKeywordOverBinaryDecimalBuildsNoValueBound() {
        MessageType schema = Types.buildMessage().required(BINARY).as(decimalType(2, 9)).named("amount").named("test");
        Attribute amount = attr("amount", DataType.KEYWORD);
        MvInRange bound = PatternPrefixBound.of(new MvLike(Source.EMPTY, amount, lit(new BytesRef("12*"), DataType.KEYWORD)));
        assertNotNull(bound);
        assertNull("implied range", predicateFor(schema, bound));
        assertNull("equality", predicateFor(schema, eq("amount", DataType.KEYWORD, new BytesRef("12.34"))));
        assertNull("IN", predicateFor(schema, new In(Source.EMPTY, amount, List.of(lit(new BytesRef("12.34"), DataType.KEYWORD)))));
        assertNull("STARTS_WITH", predicateFor(schema, new StartsWith(Source.EMPTY, amount, lit(new BytesRef("12"), DataType.KEYWORD))));
        assertNotNull("IS NULL reads only the null count", predicateFor(schema, new IsNull(Source.EMPTY, amount)));

        MessageType stringSchema = Types.buildMessage().required(BINARY).as(stringType()).named("amount").named("test");
        assertNotNull("a string leaf still pushes", predicateFor(stringSchema, bound));
    }

    /** Statistics are only reachable at a non-repeated leaf, so over a list the implied range builds nothing. */
    public void testImpliedPatternPrefixRangeBuildsNothingOverAList() {
        MvInRange overList = PatternPrefixBound.of(
            new MvLike(Source.EMPTY, attr("tags", DataType.KEYWORD), lit(new BytesRef("abc*"), DataType.KEYWORD))
        );
        assertNotNull(overList);
        assertNull("3-level LIST", predicateFor(stringListSchema(), overList));
        MvInRange overRepeated = PatternPrefixBound.of(
            new MvRLike(Source.EMPTY, attr("String_list", DataType.KEYWORD), lit(new BytesRef("abc.*"), DataType.KEYWORD))
        );
        assertNotNull(overRepeated);
        assertNull("2-level repeated leaf", predicateFor(repeatedStringSchema(), overRepeated));
    }

    public void testListValuedKeywordBoundIsNotRenderedAsAString() {
        // On a keyword column a list-valued bound does not throw, it stringifies: mv_less(region, ["zzz"]) pushed
        // LTE("[zzz]"), which sorts below "zoo", so the row group holding region=zoo was dropped and the retained
        // filter never saw the row. Reported against a one-row file; here the same shape must build no bound for
        // the mv_ arm while the other arms of the query still push.
        MessageType schema = Types.buildMessage().required(BINARY).as(stringType()).named("region").named("test");
        Literal listOfOne = new Literal(Source.EMPTY, List.of(new BytesRef("zzz")), DataType.KEYWORD);
        Expression mvLess = new MvLess(Source.EMPTY, attr("region", DataType.KEYWORD), listOfOne);
        assertNull("a list-valued keyword bound must not become a scalar bound", predicateFor(schema, mvLess));
        FilterPredicate underAnd = predicateFor(
            schema,
            new And(
                Source.EMPTY,
                mvLess,
                new Equals(Source.EMPTY, attr("region", DataType.KEYWORD), lit(new BytesRef("zoo"), DataType.KEYWORD), null)
            )
        );
        assertNotNull("the other arm still pushes", underAnd);
        assertThat(underAnd.toString(), not(containsString("[zzz]")));
    }

    public void testMvFormWithAColumnOperandUnderOrDoesNotThrow() {
        // canConvert(And) accepts an AND when either arm converts, so mv_greater(n, m) nested in an AND under OR
        // reaches the translation, which must decline a non-literal operand rather than throw.
        MessageType schema = Types.buildMessage().required(INT64).named("n").required(INT64).named("m").named("test");
        Expression mv = new MvGreater(Source.EMPTY, attr("n", DataType.LONG), attr("m", DataType.LONG));
        assertNull(predicateFor(schema, mv));
        Expression nested = new Or(
            Source.EMPTY,
            new And(Source.EMPTY, new GreaterThan(Source.EMPTY, attr("n", DataType.LONG), lit(5L, DataType.LONG), null), mv),
            new Equals(Source.EMPTY, attr("n", DataType.LONG), lit(1L, DataType.LONG), null)
        );
        predicateFor(schema, nested);
    }

    public void testListValuedBoundUnderAndDeclinesInsteadOfThrowing() {
        // canConvert(And) is an OR of its arms, so an And whose other arm converts carries a list-valued mv_ bound
        // past the canConvert-level decline and into both the statistics and the row paths. A user can write this
        // shape (WHERE mv_in_range(id, [1, 2], 9) AND id == 5), so each arm must decline the list itself rather
        // than cast it to a Number.
        MessageType schema = Types.buildMessage().required(INT64).named("id").named("test");
        Literal list = new Literal(Source.EMPTY, List.of(1L, 2L), DataType.LONG);
        Expression scalar = eq("id", DataType.LONG, 5L);
        List<Expression> shapes = List.of(
            new MvInRange(Source.EMPTY, attr("id", DataType.LONG), list, lit(9L, DataType.LONG)),
            new MvInRange(Source.EMPTY, attr("id", DataType.LONG), lit(1L, DataType.LONG), list),
            new MvGreater(Source.EMPTY, attr("id", DataType.LONG), list),
            new MvLess(Source.EMPTY, attr("id", DataType.LONG), list)
        );
        FilterPredicate scalarOnly = predicateFor(schema, scalar);
        for (Expression mv : shapes) {
            Expression and = new And(Source.EMPTY, mv, scalar);
            // The list arm declines and the AND keeps its other arm, exactly as if the list arm were absent.
            assertEquals(mv.toString(), scalarOnly.toString(), predicateFor(schema, and).toString());
            Block block = blockFactory.newLongArrayVector(new long[] { 1L, 5L, 9L }, 3).asBlock();
            try {
                WordMask mask = new ParquetPushedExpressions(List.of(and)).evaluateFilter(Map.of("id", block), 3, new WordMask());
                assertNotNull(mv.toString(), mask);
                assertArrayEquals(mv.toString(), new int[] { 1 }, mask.survivingPositions());
            } finally {
                block.close();
            }
        }
    }

    /** Acceptance test: root CIDR_MATCH translates to IpIntervalSetPredicate. */
    public void testCidrMatchToFilterPredicateAcceptance() {
        MessageType schema = Types.buildMessage().optional(BINARY).as(stringType()).named("src_ip").named("test");
        Attribute srcIp = attr("src_ip", DataType.IP);

        FilterPredicate singleBlock = predicateFor(
            schema,
            new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("10.0.0.0/8"), DataType.KEYWORD)))
        );
        assertTrue(singleBlock instanceof Operators.UserDefined<?, ?>);
        assertTrue(((Operators.UserDefined<?, ?>) singleBlock).getUserDefinedPredicate() instanceof IpIntervalSetPredicate);

        FilterPredicate multiBlock = predicateFor(
            schema,
            new CIDRMatch(
                Source.EMPTY,
                srcIp,
                List.of(lit(new BytesRef("10.0.0.0/8"), DataType.KEYWORD), lit(new BytesRef("2001:db8::/32"), DataType.TEXT))
            )
        );
        assertTrue(multiBlock instanceof Operators.UserDefined<?, ?>);
        IpIntervalSetPredicate multiUdp = (IpIntervalSetPredicate) ((Operators.UserDefined<?, ?>) multiBlock).getUserDefinedPredicate();
        assertEquals(2, multiUdp.intervalCount());

        FilterPredicate singleAddr = predicateFor(
            schema,
            new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("10.0.0.1"), DataType.KEYWORD)))
        );
        assertTrue(singleAddr instanceof Operators.UserDefined<?, ?>);
        IpIntervalSetPredicate singleUdp = (IpIntervalSetPredicate) ((Operators.UserDefined<?, ?>) singleAddr).getUserDefinedPredicate();
        assertEquals(1, singleUdp.intervalCount());
    }

    /**
     * <b>Guard test</b>: invalid/non-foldable CIDR blocks, {@code NOT(CIDR_MATCH)},
     * {@code OR} with {@code CIDR_MATCH}, {@code FLBA(8)} / {@code LIST<string>}, and
     * {@code toPruningFilterPredicate} ({@code allowBinary == false}) decline the CIDR arm,
     * while {@code AND} and {@code OR(AND(..., CIDR_MATCH), ...)} translate with
     * {@code allConjunctsExact == false} and stay in sync with {@code predicateColumnNames()}.
     */
    public void testCidrMatchGuards() {
        MessageType schema = Types.buildMessage()
            .optional(INT64)
            .named("id")
            .optional(BINARY)
            .as(stringType())
            .named("src_ip")
            .optional(BINARY)
            .as(stringType())
            .named("label")
            .named("test");
        Attribute srcIp = attr("src_ip", DataType.IP);

        // Invalid or non-foldable CIDR blocks decline
        for (Expression badSpec : List.of(
            lit(new BytesRef("::ffff:10.0.0.0/104"), DataType.KEYWORD),
            lit(new BytesRef("not-a-cidr"), DataType.KEYWORD),
            lit(new BytesRef("999.0.0.0/8"), DataType.KEYWORD),
            new Concat(Source.EMPTY, lit(new BytesRef("10.0.0.0"), DataType.KEYWORD), List.of(lit(new BytesRef("/8"), DataType.KEYWORD))),
            attr("label", DataType.KEYWORD)
        )) {
            assertNull(
                "Expected null for bad CIDR spec " + badSpec,
                predicateFor(schema, new CIDRMatch(Source.EMPTY, srcIp, List.of(badSpec)))
            );
        }

        Expression validCidr = new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("10.0.0.0/8"), DataType.KEYWORD)));
        Expression idGeZero = new GreaterThanOrEqual(Source.EMPTY, attr("id", DataType.LONG), lit(0L, DataType.LONG), null);
        Expression labelEq = eq("label", DataType.KEYWORD, new BytesRef("web"));
        FilterPredicate expectedCidr = predicateFor(schema, validCidr);
        FilterPredicate expectedLabel = FilterApi.eq(FilterApi.binaryColumn("label"), Binary.fromString("web"));
        assertNotNull(expectedCidr);

        // NOT(CIDR_MATCH) declines native filter translation (evaluated via late-mat + FilterExec)
        assertNull(predicateFor(schema, new Not(Source.EMPTY, validCidr)));

        // CIDR_MATCH inside AND translates both arms (inexact); OR(CIDR_MATCH, ...) declines via canConvert
        ParquetPushedExpressions.TranslatedFilter andTranslated = new ParquetPushedExpressions(
            List.of(new And(Source.EMPTY, validCidr, labelEq))
        ).toTranslatedFilter(schema, Map.of());
        assertTrue(andTranslated.predicate() instanceof Operators.And);
        Operators.And leftCidrAnd = (Operators.And) andTranslated.predicate();
        assertEquals(expectedCidr.toString(), leftCidrAnd.getLeft().toString());
        assertEquals(expectedLabel, leftCidrAnd.getRight());
        assertFalse(andTranslated.allConjunctsExact());
        FilterPredicate rightCidrPred = predicateFor(schema, new And(Source.EMPTY, labelEq, validCidr));
        assertTrue(rightCidrPred instanceof Operators.And);
        Operators.And rightCidrAnd = (Operators.And) rightCidrPred;
        assertEquals(expectedLabel, rightCidrAnd.getLeft());
        assertEquals(expectedCidr.toString(), rightCidrAnd.getRight().toString());
        Expression directOr = new Or(Source.EMPTY, validCidr, labelEq);
        assertFalse(ParquetFilterPushdownSupport.canConvert(directOr));
        assertNull(predicateFor(schema, directOr));

        // OR(AND(id >= 0, CIDR_MATCH), label == "web") emits Operators.Or containing the CIDR UDP
        // and includes src_ip in predicateColumnNames() for dictionary preloading (while keeping
        // src_ip out of lateMaterializationColumnNames()).
        Expression orAndCidr = new Or(Source.EMPTY, new And(Source.EMPTY, idGeZero, validCidr), labelEq);
        ParquetPushedExpressions orAndPushed = new ParquetPushedExpressions(List.of(orAndCidr));
        ParquetPushedExpressions.TranslatedFilter orAndTranslated = orAndPushed.toTranslatedFilter(schema, Map.of());
        assertTrue(orAndTranslated.predicate() instanceof Operators.Or);
        assertFalse(orAndTranslated.allConjunctsExact());
        Operators.Or translatedOr = (Operators.Or) orAndTranslated.predicate();
        assertTrue(translatedOr.getLeft() instanceof Operators.And);
        Operators.And translatedLeftAnd = (Operators.And) translatedOr.getLeft();
        assertEquals(FilterApi.gtEq(FilterApi.longColumn("id"), 0L), translatedLeftAnd.getLeft());
        assertEquals(expectedCidr.toString(), translatedLeftAnd.getRight().toString());
        assertEquals(expectedLabel, translatedOr.getRight());
        assertEquals(Set.of("src_ip", "id", "label"), orAndPushed.predicateColumnNames());
        assertEquals(Set.of("id", "label"), orAndPushed.lateMaterializationColumnNames());

        // NOT(OR(AND(...))) and AND(id >= 0, NOT(CIDR_MATCH)) exclude src_ip from both translation
        // and predicateColumnNames().
        ParquetPushedExpressions notOrAndPushed = new ParquetPushedExpressions(List.of(new Not(Source.EMPTY, orAndCidr)));
        assertNull(notOrAndPushed.toFilterPredicate(schema));
        assertEquals(Set.of("id", "label"), notOrAndPushed.predicateColumnNames());

        ParquetPushedExpressions andNotCidrPushed = new ParquetPushedExpressions(
            List.of(new And(Source.EMPTY, idGeZero, new Not(Source.EMPTY, validCidr)))
        );
        FilterPredicate andNotCidrPred = andNotCidrPushed.toFilterPredicate(schema);
        assertEquals(FilterApi.gtEq(FilterApi.longColumn("id"), 0L), andNotCidrPred);
        assertEquals(Set.of("id"), andNotCidrPushed.predicateColumnNames());

        // Unsupported FLBA width (e.g. FLBA(8)) and LIST<string> decline
        MessageType flba8Schema = Types.buildMessage().optional(FIXED_LEN_BYTE_ARRAY).length(8).named("src_ip").named("test");
        assertNull(predicateFor(flba8Schema, validCidr));
        MessageType listSchema = Types.buildMessage()
            .optionalList()
            .element(Types.optional(BINARY).as(stringType()).named("element"))
            .named("src_ip")
            .named("test");
        assertNull(predicateFor(listSchema, validCidr));

        // toPruningFilterPredicate (allowBinary == false) declines
        assertNull(
            new ParquetPushedExpressions(List.of(validCidr)).toPruningFilterPredicate(
                schema,
                Map.of(),
                Set.of("src_ip"),
                Map.of("src_ip", new String[] { "src_ip" })
            )
        );
    }

    private static FilterPredicate predicateFor(MessageType schema, Expression expr) {
        return new ParquetPushedExpressions(List.of(expr)).toFilterPredicate(schema);
    }

    public void testDeclaredIpToFilterPredicateAcceptance() {
        MessageType schema = Types.buildMessage().optional(BINARY).as(stringType()).named("src_ip").named("test");
        BytesRef ip1 = StringUtils.parseIP("10.0.0.1");
        BytesRef ip2 = StringUtils.parseIP("10.0.0.2");
        Attribute srcIp = attr("src_ip", DataType.IP);

        assertTrue(predicateFor(schema, eq("src_ip", DataType.IP, ip1)) instanceof Operators.UserDefined<?, ?>);
        assertTrue(predicateFor(schema, new NotEquals(Source.EMPTY, srcIp, lit(ip1, DataType.IP), null)) instanceof Operators.Not);
        assertTrue(
            predicateFor(schema, new LessThan(Source.EMPTY, srcIp, lit(ip1, DataType.IP), null)) instanceof Operators.UserDefined<?, ?>
        );
        assertTrue(
            predicateFor(schema, new LessThanOrEqual(Source.EMPTY, srcIp, lit(ip1, DataType.IP), null)) instanceof Operators.UserDefined<
                ?,
                ?>
        );
        assertTrue(
            predicateFor(schema, new GreaterThan(Source.EMPTY, srcIp, lit(ip1, DataType.IP), null)) instanceof Operators.UserDefined<?, ?>
        );
        assertTrue(
            predicateFor(schema, new GreaterThanOrEqual(Source.EMPTY, srcIp, lit(ip1, DataType.IP), null)) instanceof Operators.UserDefined<
                ?,
                ?>
        );
        assertTrue(
            predicateFor(
                schema,
                new In(Source.EMPTY, srcIp, List.of(lit(ip1, DataType.IP), lit(ip2, DataType.IP)))
            ) instanceof Operators.UserDefined<?, ?>
        );
        assertTrue(
            predicateFor(
                schema,
                new Not(Source.EMPTY, new In(Source.EMPTY, srcIp, List.of(lit(ip1, DataType.IP), lit(ip2, DataType.IP))))
            ) instanceof Operators.Not
        );
        assertTrue(predicateFor(schema, new MvContains(Source.EMPTY, srcIp, lit(ip1, DataType.IP))) instanceof Operators.UserDefined<?, ?>);
        assertTrue(
            predicateFor(
                schema,
                new MvIntersects(Source.EMPTY, srcIp, new Literal(Source.EMPTY, List.of(ip1, ip2), DataType.IP))
            ) instanceof Operators.UserDefined<?, ?>
        );
        assertTrue(predicateFor(schema, new MvGreater(Source.EMPTY, srcIp, lit(ip1, DataType.IP))) instanceof Operators.UserDefined<?, ?>);
        assertTrue(predicateFor(schema, new MvLess(Source.EMPTY, srcIp, lit(ip1, DataType.IP))) instanceof Operators.UserDefined<?, ?>);
        assertEquals(FilterApi.notEq(FilterApi.binaryColumn("src_ip"), null), predicateFor(schema, new IsNotNull(Source.EMPTY, srcIp)));
    }

    public void testDeclaredIpPhysicalTypeAndAnnotationGate() {
        BytesRef ip1 = StringUtils.parseIP("10.0.0.1");
        BytesRef ip2 = StringUtils.parseIP("10.0.0.2");
        Attribute srcIp = attr("src_ip", DataType.IP);
        Expression eqExpr = eq("src_ip", DataType.IP, ip1);
        Expression inExpr = new In(Source.EMPTY, srcIp, List.of(lit(ip1, DataType.IP), lit(ip2, DataType.IP)));

        List<MessageType> acceptedSchemas = List.of(
            Types.buildMessage().optional(BINARY).named("src_ip").named("test"),
            Types.buildMessage().optional(BINARY).as(stringType()).named("src_ip").named("test"),
            Types.buildMessage().optional(BINARY).as(LogicalTypeAnnotation.enumType()).named("src_ip").named("test"),
            Types.buildMessage().optional(BINARY).as(LogicalTypeAnnotation.jsonType()).named("src_ip").named("test")
        );
        for (MessageType schema : acceptedSchemas) {
            assertTrue("Expected UserDefined for " + schema, predicateFor(schema, eqExpr) instanceof Operators.UserDefined<?, ?>);
            assertTrue("Expected UserDefined IN for " + schema, predicateFor(schema, inExpr) instanceof Operators.UserDefined<?, ?>);
        }

        List<MessageType> nativeIpSchemas = List.of(
            Types.buildMessage().optional(FIXED_LEN_BYTE_ARRAY).length(16).named("src_ip").named("test"),
            Types.buildMessage()
                .optional(FIXED_LEN_BYTE_ARRAY)
                .length(16)
                .as(LogicalTypeAnnotation.uuidType())
                .named("src_ip")
                .named("test"),
            Types.buildMessage().optional(FIXED_LEN_BYTE_ARRAY).length(4).named("src_ip").named("test")
        );
        for (MessageType schema : nativeIpSchemas) {
            assertTrue("Expected native Eq for " + schema, predicateFor(schema, eqExpr) instanceof Operators.Eq<?>);
            assertTrue("Expected native In for " + schema, predicateFor(schema, inExpr) instanceof Operators.In<?>);
        }

        List<MessageType> declinedSchemas = List.of(
            Types.buildMessage().optional(FIXED_LEN_BYTE_ARRAY).length(8).named("src_ip").named("test"),
            Types.buildMessage().optional(FIXED_LEN_BYTE_ARRAY).length(16).as(decimalType(0, 38)).named("src_ip").named("test"),
            Types.buildMessage().optional(BINARY).as(decimalType(2, 5)).named("src_ip").named("test"),
            Types.buildMessage().optional(BINARY).as(LogicalTypeAnnotation.bsonType()).named("src_ip").named("test"),
            Types.buildMessage()
                .optionalList()
                .element(Types.optional(BINARY).as(stringType()).named("element"))
                .named("src_ip")
                .named("test"),
            Types.buildMessage().repeated(BINARY).as(stringType()).named("src_ip").named("test")
        );
        for (MessageType schema : declinedSchemas) {
            assertNull("Expected null EQ for " + schema, predicateFor(schema, eqExpr));
            assertNull("Expected null IN for " + schema, predicateFor(schema, inExpr));
        }
    }

    public void testDeclaredIpNullBoundaryLiteralTypeAndShapeGuards() {
        MessageType schema = Types.buildMessage()
            .optional(BINARY)
            .as(stringType())
            .named("src_ip")
            .optional(BINARY)
            .as(stringType())
            .named("label")
            .named("test");
        Attribute srcIp = attr("src_ip", DataType.IP);
        BytesRef ip1 = StringUtils.parseIP("10.0.0.1");
        BytesRef minIp = StringUtils.parseIP("::");
        BytesRef maxIp = StringUtils.parseIP("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff");

        // IS NULL and NOT(IS NOT NULL) decline on BINARY; IS NOT NULL pushes on BINARY; all three push on FLBA(16);
        // LIST / REPEATED decline
        assertNull(predicateFor(schema, new IsNull(Source.EMPTY, srcIp)));
        assertNull(predicateFor(schema, new Not(Source.EMPTY, new IsNotNull(Source.EMPTY, srcIp))));
        assertEquals(FilterApi.notEq(FilterApi.binaryColumn("src_ip"), null), predicateFor(schema, new IsNotNull(Source.EMPTY, srcIp)));
        MessageType flba16Schema = Types.buildMessage().optional(FIXED_LEN_BYTE_ARRAY).length(16).named("src_ip").named("test");
        assertEquals(
            FilterApi.notEq(FilterApi.binaryColumn("src_ip"), null),
            predicateFor(flba16Schema, new IsNotNull(Source.EMPTY, srcIp))
        );
        assertEquals(FilterApi.eq(FilterApi.binaryColumn("src_ip"), null), predicateFor(flba16Schema, new IsNull(Source.EMPTY, srcIp)));
        assertEquals(
            FilterApi.eq(FilterApi.binaryColumn("src_ip"), null),
            predicateFor(flba16Schema, new Not(Source.EMPTY, new IsNotNull(Source.EMPTY, srcIp)))
        );
        assertNull(
            predicateFor(
                Types.buildMessage()
                    .optionalList()
                    .element(Types.optional(BINARY).as(stringType()).named("element"))
                    .named("src_ip")
                    .named("test"),
                new IsNotNull(Source.EMPTY, srcIp)
            )
        );
        assertNull(
            predicateFor(
                Types.buildMessage().repeated(BINARY).as(stringType()).named("src_ip").named("test"),
                new IsNotNull(Source.EMPTY, srcIp)
            )
        );

        // Extreme boundaries: < :: and > ffff:... produce empty interval-set predicates; <= :: and >= ffff:... push
        FilterPredicate ltMin = predicateFor(schema, new LessThan(Source.EMPTY, srcIp, lit(minIp, DataType.IP), null));
        assertTrue(ltMin instanceof Operators.UserDefined<?, ?>);
        assertSame(IpIntervalSetPredicate.empty(), ((Operators.UserDefined<?, ?>) ltMin).getUserDefinedPredicate());
        FilterPredicate gtMax = predicateFor(schema, new GreaterThan(Source.EMPTY, srcIp, lit(maxIp, DataType.IP), null));
        assertTrue(gtMax instanceof Operators.UserDefined<?, ?>);
        assertSame(IpIntervalSetPredicate.empty(), ((Operators.UserDefined<?, ?>) gtMax).getUserDefinedPredicate());
        assertTrue(
            predicateFor(schema, new LessThanOrEqual(Source.EMPTY, srcIp, lit(minIp, DataType.IP), null)) instanceof Operators.UserDefined<
                ?,
                ?>
        );
        assertTrue(
            predicateFor(
                schema,
                new GreaterThanOrEqual(Source.EMPTY, srcIp, lit(maxIp, DataType.IP), null)
            ) instanceof Operators.UserDefined<?, ?>
        );

        // Literal type gate: 16-byte KEYWORD literal must decline across all IP value operators
        BytesRef fake16ByteKw = new BytesRef("2001:db8:0:0::12");
        assertEquals(16, fake16ByteKw.length);
        Literal kw16 = lit(fake16ByteKw, DataType.KEYWORD);
        assertNull(predicateFor(schema, new Equals(Source.EMPTY, srcIp, kw16, null)));
        assertNull(predicateFor(schema, new In(Source.EMPTY, srcIp, List.of(lit(ip1, DataType.IP), kw16))));
        assertNull(predicateFor(schema, new Range(Source.EMPTY, srcIp, kw16, true, lit(ip1, DataType.IP), true, ZoneOffset.UTC)));
        assertNull(predicateFor(schema, new MvContains(Source.EMPTY, srcIp, kw16)));
        assertNull(
            predicateFor(schema, new MvIntersects(Source.EMPTY, srcIp, new Literal(Source.EMPTY, List.of(fake16ByteKw), DataType.KEYWORD)))
        );
        assertNull(predicateFor(schema, new MvInRange(Source.EMPTY, srcIp, kw16, lit(ip1, DataType.IP))));
        assertNull(predicateFor(schema, new MvGreater(Source.EMPTY, srcIp, kw16)));
        assertNull(predicateFor(schema, new MvLess(Source.EMPTY, srcIp, kw16)));

        // mv_* on flat BINARY vs LIST<string> (mv_in_range declines via ParquetFilterPushdownSupport.declinesRange)
        assertNull(predicateFor(schema, new MvInRange(Source.EMPTY, srcIp, lit(minIp, DataType.IP), lit(ip1, DataType.IP))));
        MessageType listSchema = Types.buildMessage()
            .optionalList()
            .element(Types.optional(BINARY).as(stringType()).named("element"))
            .named("src_ip")
            .named("test");
        assertNull(predicateFor(listSchema, new MvContains(Source.EMPTY, srcIp, lit(ip1, DataType.IP))));
        assertNull(predicateFor(listSchema, new MvIntersects(Source.EMPTY, srcIp, new Literal(Source.EMPTY, List.of(ip1), DataType.IP))));
        assertNull(predicateFor(listSchema, new MvGreater(Source.EMPTY, srcIp, lit(ip1, DataType.IP))));
        assertNull(predicateFor(listSchema, new MvLess(Source.EMPTY, srcIp, lit(ip1, DataType.IP))));

        // toPruningFilterPredicate (allowBinary == false) declines IP predicates
        Map<String, String[]> boundPaths = Map.of("src_ip", new String[] { "src_ip" });
        assertNull(
            new ParquetPushedExpressions(List.of(eq("src_ip", DataType.IP, ip1))).toPruningFilterPredicate(
                schema,
                Map.of(),
                Set.of("src_ip"),
                boundPaths
            )
        );
        assertNull(
            new ParquetPushedExpressions(List.of(new In(Source.EMPTY, srcIp, List.of(lit(ip1, DataType.IP))))).toPruningFilterPredicate(
                schema,
                Map.of(),
                Set.of("src_ip"),
                boundPaths
            )
        );
        assertNull(
            new ParquetPushedExpressions(List.of(new IsNotNull(Source.EMPTY, srcIp))).toPruningFilterPredicate(
                schema,
                Map.of(),
                Set.of("src_ip"),
                boundPaths
            )
        );

        // OR with keyword arm pushes; NOT(AND(ip == x, LIKE)) declines
        Expression orExpr = new Or(Source.EMPTY, eq("src_ip", DataType.IP, ip1), eq("label", DataType.KEYWORD, new BytesRef("web")));
        assertTrue(predicateFor(schema, orExpr) instanceof Operators.Or);
        Expression notAndLike = new Not(
            Source.EMPTY,
            new And(
                Source.EMPTY,
                eq("src_ip", DataType.IP, ip1),
                new WildcardLike(Source.EMPTY, attr("label", DataType.KEYWORD), new WildcardPattern("web*"))
            )
        );
        assertNull(predicateFor(schema, notAndLike));

        // TranslatedFilter.allConjunctsExact() is false for IP (recheck required)
        ParquetPushedExpressions.TranslatedFilter translated = new ParquetPushedExpressions(List.of(eq("src_ip", DataType.IP, ip1)))
            .toTranslatedFilter(schema, Map.of());
        assertNotNull(translated.predicate());
        assertFalse(translated.allConjunctsExact());
    }

    public void testNumericDeclaredIpToFilterPredicateAcceptance() {
        BytesRef ipLow = StringUtils.parseIP("10.0.0.1");
        BytesRef ipMid = StringUtils.parseIP("128.0.0.0");
        BytesRef ipHigh = StringUtils.parseIP("192.168.1.1");
        BytesRef ipv6 = StringUtils.parseIP("2001:db8::1");
        Attribute srcIp = attr("src_ip", DataType.IP);
        Map<String, String[]> boundPaths = Map.of("src_ip", new String[] { "src_ip" });

        // UINT_32 (physical INT32 with intType(32, false))
        MessageType u32Schema = Types.buildMessage().optional(INT32).as(intType(32, false)).named("src_ip").named("test");
        var u32Col = FilterApi.intColumn("src_ip");
        assertEquals(FilterApi.eq(u32Col, 0x0A000001), predicateFor(u32Schema, eq("src_ip", DataType.IP, ipLow)));
        assertEquals(
            FilterApi.gtEq(u32Col, Integer.MIN_VALUE),
            predicateFor(u32Schema, new GreaterThanOrEqual(Source.EMPTY, srcIp, lit(ipMid, DataType.IP), null))
        );
        assertEquals(
            FilterApi.notEq(u32Col, 0xC0A80101),
            predicateFor(u32Schema, new NotEquals(Source.EMPTY, srcIp, lit(ipHigh, DataType.IP), null))
        );
        assertEquals(
            FilterApi.in(u32Col, Set.of(0x0A000001, 0xC0A80101)),
            predicateFor(u32Schema, new In(Source.EMPTY, srcIp, List.of(lit(ipLow, DataType.IP), lit(ipHigh, DataType.IP))))
        );
        assertEquals(
            FilterApi.in(u32Col, Set.of(0x0A000001)),
            predicateFor(u32Schema, new In(Source.EMPTY, srcIp, List.of(lit(ipLow, DataType.IP), lit(ipv6, DataType.IP))))
        );
        assertEquals(FilterApi.eq(u32Col, null), predicateFor(u32Schema, new IsNull(Source.EMPTY, srcIp)));
        assertEquals(FilterApi.notEq(u32Col, null), predicateFor(u32Schema, new IsNotNull(Source.EMPTY, srcIp)));
        assertEquals(FilterApi.eq(u32Col, null), predicateFor(u32Schema, new Not(Source.EMPTY, new IsNotNull(Source.EMPTY, srcIp))));
        Expression cidr192 = new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("192.168.0.0/16"), DataType.KEYWORD)));
        assertEquals(
            FilterApi.and(FilterApi.gtEq(u32Col, 0xC0A80000), FilterApi.ltEq(u32Col, 0xC0A8FFFF)),
            predicateFor(u32Schema, cidr192)
        );
        assertEquals(
            FilterApi.eq(u32Col, 0x0A000001),
            predicateFor(
                u32Schema,
                new CIDRMatch(
                    Source.EMPTY,
                    srcIp,
                    List.of(lit(new BytesRef("10.0.0.1"), DataType.KEYWORD), lit(new BytesRef("2001:db8::/32"), DataType.KEYWORD))
                )
            )
        );
        assertEquals(
            FilterApi.and(FilterApi.gtEq(u32Col, 0), FilterApi.ltEq(u32Col, -1)),
            predicateFor(u32Schema, new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("::/0"), DataType.KEYWORD))))
        );
        assertEquals(FilterApi.eq(u32Col, 0x0A000001), pruningPredicateFor(u32Schema, eq("src_ip", DataType.IP, ipLow), boundPaths));
        assertEquals(FilterApi.eq(u32Col, null), pruningPredicateFor(u32Schema, new IsNull(Source.EMPTY, srcIp), boundPaths));
        assertEquals(
            FilterApi.and(FilterApi.gtEq(u32Col, 0xC0A80000), FilterApi.ltEq(u32Col, 0xC0A8FFFF)),
            pruningPredicateFor(u32Schema, cidr192, boundPaths)
        );

        // INT64 (unannotated and signed INT_64)
        for (MessageType i64Schema : List.of(
            Types.buildMessage().optional(INT64).named("src_ip").named("test"),
            Types.buildMessage().optional(INT64).as(intType(64, true)).named("src_ip").named("test")
        )) {
            var i64Col = FilterApi.longColumn("src_ip");
            assertEquals(FilterApi.eq(i64Col, 0x0A000001L), predicateFor(i64Schema, eq("src_ip", DataType.IP, ipLow)));
            assertEquals(
                FilterApi.gtEq(i64Col, 0xC0A80101L),
                predicateFor(i64Schema, new GreaterThanOrEqual(Source.EMPTY, srcIp, lit(ipHigh, DataType.IP), null))
            );
            assertEquals(
                FilterApi.in(i64Col, Set.of(0x0A000001L, 0xC0A80101L)),
                predicateFor(i64Schema, new In(Source.EMPTY, srcIp, List.of(lit(ipLow, DataType.IP), lit(ipHigh, DataType.IP))))
            );
            assertNull(predicateFor(i64Schema, new IsNull(Source.EMPTY, srcIp)));
            assertNull(predicateFor(i64Schema, new Not(Source.EMPTY, new IsNotNull(Source.EMPTY, srcIp))));
            assertEquals(FilterApi.notEq(i64Col, null), predicateFor(i64Schema, new IsNotNull(Source.EMPTY, srcIp)));
            assertEquals(
                FilterApi.and(FilterApi.gtEq(i64Col, 0xC0A80000L), FilterApi.ltEq(i64Col, 0xC0A8FFFFL)),
                predicateFor(i64Schema, cidr192)
            );
            assertNull(pruningPredicateFor(i64Schema, new IsNull(Source.EMPTY, srcIp), boundPaths));
            assertEquals(FilterApi.notEq(i64Col, null), pruningPredicateFor(i64Schema, new IsNotNull(Source.EMPTY, srcIp), boundPaths));
        }
    }

    public void testNumericDeclaredIpGuards() {
        BytesRef ipv6 = StringUtils.parseIP("2001:db8::1");
        BytesRef loopback6 = StringUtils.parseIP("::1");
        Attribute srcIp = attr("src_ip", DataType.IP);
        Expression idGeZero = new GreaterThanOrEqual(Source.EMPTY, attr("id", DataType.LONG), lit(0L, DataType.LONG), null);
        Expression labelEq = eq("label", DataType.KEYWORD, new BytesRef("web"));
        Expression likeExpr = new WildcardLike(Source.EMPTY, attr("label", DataType.KEYWORD), new WildcardPattern("web*"));
        MessageType u32Schema = Types.buildMessage()
            .optional(INT64)
            .named("id")
            .optional(INT32)
            .as(intType(32, false))
            .named("src_ip")
            .optional(BINARY)
            .as(stringType())
            .named("label")
            .named("test");
        MessageType i64Schema = Types.buildMessage()
            .optional(INT64)
            .named("id")
            .optional(INT64)
            .named("src_ip")
            .optional(BINARY)
            .as(stringType())
            .named("label")
            .named("test");

        Expression pureV6Cidr = new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("2001:db8::/32"), DataType.KEYWORD)));
        Expression validV4Cidr = new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("10.0.0.0/8"), DataType.KEYWORD)));

        for (MessageType schema : List.of(u32Schema, i64Schema)) {
            assertNull(predicateFor(schema, eq("src_ip", DataType.IP, ipv6)));
            assertNull(predicateFor(schema, new NotEquals(Source.EMPTY, srcIp, lit(ipv6, DataType.IP), null)));
            assertNull(predicateFor(schema, new LessThan(Source.EMPTY, srcIp, lit(loopback6, DataType.IP), null)));
            assertNull(predicateFor(schema, new In(Source.EMPTY, srcIp, List.of(lit(ipv6, DataType.IP), lit(loopback6, DataType.IP)))));
            assertNull(predicateFor(schema, new Not(Source.EMPTY, eq("src_ip", DataType.IP, ipv6))));
            assertNull(predicateFor(schema, new Not(Source.EMPTY, new In(Source.EMPTY, srcIp, List.of(lit(ipv6, DataType.IP))))));
            assertNull(predicateFor(schema, pureV6Cidr));
            assertNull(predicateFor(schema, new Or(Source.EMPTY, pureV6Cidr, idGeZero)));
            assertNull(predicateFor(schema, new Or(Source.EMPTY, idGeZero, new And(Source.EMPTY, pureV6Cidr, likeExpr))));
            assertEquals(
                FilterApi.or(
                    FilterApi.gtEq(FilterApi.longColumn("id"), 0L),
                    FilterApi.eq(FilterApi.binaryColumn("label"), Binary.fromString("web"))
                ),
                predicateFor(schema, new Or(Source.EMPTY, new And(Source.EMPTY, pureV6Cidr, idGeZero), labelEq))
            );
            assertEquals(FilterApi.gtEq(FilterApi.longColumn("id"), 0L), predicateFor(schema, new And(Source.EMPTY, pureV6Cidr, idGeZero)));
            assertNull(predicateFor(schema, new Not(Source.EMPTY, validV4Cidr)));
        }

        // Disjoint CIDR interval cap: 64 disjoint /32s push balanced OR (depth <= 7); 65 decline cleanly
        List<Expression> cidrs64 = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            cidrs64.add(lit(new BytesRef("10.0." + (i * 2) + ".1"), DataType.KEYWORD));
        }
        FilterPredicate pred64 = predicateFor(u32Schema, new CIDRMatch(Source.EMPTY, srcIp, cidrs64));
        assertTrue(pred64 instanceof Operators.Or);
        int depth = orDepth(pred64);
        assertTrue("Expected balanced OR tree depth <= 7, got " + depth, depth <= 7);
        List<Expression> cidrs65 = new ArrayList<>(cidrs64);
        cidrs65.add(lit(new BytesRef("10.0.128.1"), DataType.KEYWORD));
        assertNull(predicateFor(u32Schema, new CIDRMatch(Source.EMPTY, srcIp, cidrs65)));

        // Signed INT32, UINT_64, TIMESTAMP(MILLIS), LIST<UINT_32>, LIST<INT64>, repeated INT64 all decline
        BytesRef ipLow = StringUtils.parseIP("10.0.0.1");
        List<MessageType> declinedSchemas = List.of(
            Types.buildMessage().optional(INT32).named("src_ip").named("test"),
            Types.buildMessage().optional(INT32).as(intType(32, true)).named("src_ip").named("test"),
            Types.buildMessage().optional(INT64).as(intType(64, false)).named("src_ip").named("test"),
            Types.buildMessage()
                .optional(INT64)
                .as(timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
                .named("src_ip")
                .named("test"),
            Types.buildMessage()
                .optionalList()
                .element(Types.optional(INT32).as(intType(32, false)).named("element"))
                .named("src_ip")
                .named("test"),
            Types.buildMessage().optionalList().element(Types.optional(INT64).named("element")).named("src_ip").named("test"),
            Types.buildMessage().repeated(INT64).named("src_ip").named("test")
        );
        for (MessageType schema : declinedSchemas) {
            assertNull("Expected null EQ for " + schema, predicateFor(schema, eq("src_ip", DataType.IP, ipLow)));
            assertNull("Expected null CIDR for " + schema, predicateFor(schema, validV4Cidr));
        }
    }

    private static FilterPredicate pruningPredicateFor(MessageType schema, Expression expr, Map<String, String[]> boundPaths) {
        return new ParquetPushedExpressions(List.of(expr)).toPruningFilterPredicate(schema, Map.of(), boundPaths.keySet(), boundPaths);
    }

    private static int orDepth(FilterPredicate fp) {
        return fp instanceof Operators.Or or ? 1 + Math.max(orDepth(or.getLeft()), orDepth(or.getRight())) : 0;
    }

    /**
     * Physical {@link org.apache.parquet.hadoop.metadata.ColumnPath} segments of the first leaf
     * in {@code fp}. {@code toString()} joins with '.', so it cannot tell {@code ["source.ip"]}
     * from {@code ["source","ip"]}.
     */
    private static String[] columnPath(FilterPredicate fp) {
        return firstColumn(fp).getColumnPath().toArray();
    }

    private static Operators.Column<?> firstColumn(FilterPredicate fp) {
        return fp.accept(new FilterPredicate.Visitor<Operators.Column<?>>() {
            @Override
            public <T extends Comparable<T>> Operators.Column<?> visit(Operators.Eq<T> eq) {
                return eq.getColumn();
            }

            @Override
            public <T extends Comparable<T>> Operators.Column<?> visit(Operators.NotEq<T> notEq) {
                return notEq.getColumn();
            }

            @Override
            public <T extends Comparable<T>> Operators.Column<?> visit(Operators.Lt<T> lt) {
                return lt.getColumn();
            }

            @Override
            public <T extends Comparable<T>> Operators.Column<?> visit(Operators.LtEq<T> ltEq) {
                return ltEq.getColumn();
            }

            @Override
            public <T extends Comparable<T>> Operators.Column<?> visit(Operators.Gt<T> gt) {
                return gt.getColumn();
            }

            @Override
            public <T extends Comparable<T>> Operators.Column<?> visit(Operators.GtEq<T> gtEq) {
                return gtEq.getColumn();
            }

            @Override
            public <T extends Comparable<T>> Operators.Column<?> visit(Operators.In<T> in) {
                return in.getColumn();
            }

            @Override
            public <T extends Comparable<T>> Operators.Column<?> visit(Operators.NotIn<T> notIn) {
                return notIn.getColumn();
            }

            @Override
            public <T extends Comparable<T>> Operators.Column<?> visit(Operators.Contains<T> contains) {
                throw new AssertionError("unexpected Contains");
            }

            @Override
            public Operators.Column<?> visit(Operators.And and) {
                return and.getLeft().accept(this);
            }

            @Override
            public Operators.Column<?> visit(Operators.Or or) {
                return or.getLeft().accept(this);
            }

            @Override
            public Operators.Column<?> visit(Operators.Not not) {
                return not.getPredicate().accept(this);
            }

            @Override
            public <
                T extends Comparable<T>,
                U extends org.apache.parquet.filter2.predicate.UserDefinedPredicate<T>> Operators.Column<?> visit(
                    Operators.UserDefined<T, U> udp
                ) {
                throw new AssertionError("unexpected UserDefined");
            }

            @Override
            public <
                T extends Comparable<T>,
                U extends org.apache.parquet.filter2.predicate.UserDefinedPredicate<T>> Operators.Column<?> visit(
                    Operators.LogicalNotUserDefined<T, U> udp
                ) {
                throw new AssertionError("unexpected LogicalNotUserDefined");
            }
        });
    }

    private static Expression eq(String name, DataType type, Object value) {
        return new Equals(Source.EMPTY, attr(name, type), lit(value, type), null);
    }

    private static Attribute attr(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, name, type);
    }

    /** A single-column {@code ts} INT64 schema, optionally carrying a parquet logical-type annotation. */
    private static MessageType int64Ts(LogicalTypeAnnotation annotation) {
        return annotation == null
            ? Types.buildMessage().required(INT64).named("ts").named("test")
            : Types.buildMessage().required(INT64).as(annotation).named("ts").named("test");
    }

    /** A single-column {@code ts} INT32 schema annotated {@code DATE} — the day-count INT32 datetime shape. */
    private static MessageType int32DateTs() {
        return Types.buildMessage().required(INT32).as(dateType()).named("ts").named("test");
    }

    /** The other INT32 datetime shape: {@code TIME(MILLIS)}, whose value is already the millisecond of day. */
    private static MessageType int32TimeTs() {
        return Types.buildMessage().required(INT32).as(timeType(true, LogicalTypeAnnotation.TimeUnit.MILLIS)).named("ts").named("test");
    }

    private static Literal lit(Object value, DataType type) {
        return new Literal(Source.EMPTY, value, type);
    }

    private static Literal datetimeLit(long millis) {
        return new Literal(Source.EMPTY, millis, DataType.DATETIME);
    }

    public void testRawBinaryIpFlba16AndUuidFilterAndCidrPushdown() {
        Attribute srcIp = attr("src_ip", DataType.IP);
        Attribute id = attr("id", DataType.LONG);
        Attribute label = attr("label", DataType.KEYWORD);
        BytesRef ip1 = StringUtils.parseIP("10.0.0.1");
        BytesRef ip2 = StringUtils.parseIP("10.0.0.2");
        BytesRef v6a = StringUtils.parseIP("2001:db8::1");
        BytesRef v6b = StringUtils.parseIP("fe80::1");

        List<MessageType> schemas = List.of(
            Types.buildMessage()
                .optional(INT64)
                .named("id")
                .optional(FIXED_LEN_BYTE_ARRAY)
                .length(16)
                .named("src_ip")
                .optional(BINARY)
                .as(stringType())
                .named("label")
                .named("test"),
            Types.buildMessage()
                .optional(INT64)
                .named("id")
                .optional(FIXED_LEN_BYTE_ARRAY)
                .length(16)
                .as(LogicalTypeAnnotation.uuidType())
                .named("src_ip")
                .optional(BINARY)
                .as(stringType())
                .named("label")
                .named("test")
        );

        for (MessageType schema : schemas) {
            var ipCol = FilterApi.binaryColumn("src_ip");
            Binary b1 = Binary.fromConstantByteArray(ip1.bytes, ip1.offset, ip1.length);
            Binary b2 = Binary.fromConstantByteArray(ip2.bytes, ip2.offset, ip2.length);
            Binary bv6a = Binary.fromConstantByteArray(v6a.bytes, v6a.offset, v6a.length);
            Binary bv6b = Binary.fromConstantByteArray(v6b.bytes, v6b.offset, v6b.length);

            List<Map.Entry<Expression, FilterPredicate>> scalarCases = List.of(
                Map.entry(new Equals(Source.EMPTY, srcIp, lit(ip1, DataType.IP), null), FilterApi.eq(ipCol, b1)),
                Map.entry(new NotEquals(Source.EMPTY, srcIp, lit(v6a, DataType.IP), null), FilterApi.notEq(ipCol, bv6a)),
                Map.entry(new GreaterThan(Source.EMPTY, srcIp, lit(ip1, DataType.IP), null), FilterApi.gt(ipCol, b1)),
                Map.entry(new GreaterThanOrEqual(Source.EMPTY, srcIp, lit(v6a, DataType.IP), null), FilterApi.gtEq(ipCol, bv6a)),
                Map.entry(new LessThan(Source.EMPTY, srcIp, lit(ip2, DataType.IP), null), FilterApi.lt(ipCol, b2)),
                Map.entry(new LessThanOrEqual(Source.EMPTY, srcIp, lit(v6b, DataType.IP), null), FilterApi.ltEq(ipCol, bv6b)),
                Map.entry(new IsNull(Source.EMPTY, srcIp), FilterApi.eq(ipCol, null)),
                Map.entry(new IsNotNull(Source.EMPTY, srcIp), FilterApi.notEq(ipCol, null)),
                Map.entry(new Not(Source.EMPTY, new IsNotNull(Source.EMPTY, srcIp)), FilterApi.eq(ipCol, null)),
                Map.entry(
                    new Not(Source.EMPTY, new Equals(Source.EMPTY, srcIp, lit(ip1, DataType.IP), null)),
                    FilterApi.not(FilterApi.eq(ipCol, b1))
                ),
                Map.entry(new MvContains(Source.EMPTY, srcIp, lit(ip1, DataType.IP)), FilterApi.eq(ipCol, b1)),
                Map.entry(new MvGreater(Source.EMPTY, srcIp, lit(ip1, DataType.IP)), FilterApi.gtEq(ipCol, b1)),
                Map.entry(new MvLess(Source.EMPTY, srcIp, lit(ip2, DataType.IP)), FilterApi.ltEq(ipCol, b2))
            );
            for (var c : scalarCases) {
                assertEquals(c.getValue(), predicateFor(schema, c.getKey()));
            }

            Expression inExpr = new In(Source.EMPTY, srcIp, List.of(lit(ip1, DataType.IP), lit(v6a, DataType.IP)));
            assertEquals(FilterApi.in(ipCol, Set.of(b1, bv6a)), predicateFor(schema, inExpr));
            assertEquals(FilterApi.not(FilterApi.in(ipCol, Set.of(b1, bv6a))), predicateFor(schema, new Not(Source.EMPTY, inExpr)));
            assertEquals(
                FilterApi.in(ipCol, Set.of(b1, bv6a)),
                predicateFor(schema, new MvIntersects(Source.EMPTY, srcIp, lit(List.of(ip1, v6a), DataType.IP)))
            );

            // CIDR_MATCH: range, single IP, adjacent merge, balanced multi-interval OR, and bound guard
            Expression singleBlock = new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("10.0.0.0/8"), DataType.KEYWORD)));
            Binary lo10 = Binary.fromConstantByteArray(StringUtils.parseIP("10.0.0.0").bytes);
            Binary hi10 = Binary.fromConstantByteArray(StringUtils.parseIP("10.255.255.255").bytes);
            var cidrTranslated = new ParquetPushedExpressions(List.of(singleBlock)).toTranslatedFilter(schema, Map.of());
            assertEquals(FilterApi.and(FilterApi.gtEq(ipCol, lo10), FilterApi.ltEq(ipCol, hi10)), cidrTranslated.predicate());
            assertFalse(cidrTranslated.allConjunctsExact());

            assertEquals(
                FilterApi.eq(ipCol, Binary.fromConstantByteArray(StringUtils.parseIP("10.0.0.7").bytes)),
                predicateFor(schema, new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("10.0.0.7"), DataType.KEYWORD))))
            );
            assertEquals(
                FilterApi.and(
                    FilterApi.gtEq(ipCol, lo10),
                    FilterApi.ltEq(ipCol, Binary.fromConstantByteArray(StringUtils.parseIP("10.0.0.255").bytes))
                ),
                predicateFor(
                    schema,
                    new CIDRMatch(
                        Source.EMPTY,
                        srcIp,
                        List.of(lit(new BytesRef("10.0.0.0/25"), DataType.KEYWORD), lit(new BytesRef("10.0.0.128/25"), DataType.KEYWORD))
                    )
                )
            );

            // 4 disjoint CIDRs build a balanced Or(Or(...), Or(...)) tree
            FilterPredicate balancedFour = predicateFor(schema, disjointCidrExpr(srcIp, 4));
            assertTrue(balancedFour instanceof Operators.Or);
            Operators.Or rootOr = (Operators.Or) balancedFour;
            assertTrue(rootOr.getLeft() instanceof Operators.Or);
            assertTrue(rootOr.getRight() instanceof Operators.Or);

            // Within cap (64) translates; above cap (65 and 512) declines without StackOverflowError
            assertTrue(
                predicateFor(schema, disjointCidrExpr(srcIp, ParquetPushedExpressions.MAX_NATIVE_CIDR_INTERVALS)) instanceof Operators.Or
            );
            assertNull(predicateFor(schema, disjointCidrExpr(srcIp, ParquetPushedExpressions.MAX_NATIVE_CIDR_INTERVALS + 1)));
            assertNull(predicateFor(schema, disjointCidrExpr(srcIp, 512)));

            // NOT(CIDR_MATCH), Range, MvInRange, allowBinary=false decline; OR(AND(id >= 0, CIDR_MATCH), label == "web") translates
            assertNull(predicateFor(schema, new Not(Source.EMPTY, singleBlock)));
            assertNull(
                predicateFor(
                    schema,
                    new Range(Source.EMPTY, srcIp, lit(ip1, DataType.IP), true, lit(ip2, DataType.IP), true, ZoneOffset.UTC)
                )
            );
            assertNull(predicateFor(schema, new MvInRange(Source.EMPTY, srcIp, lit(ip1, DataType.IP), lit(ip2, DataType.IP))));
            assertNull(
                new ParquetPushedExpressions(List.of(singleBlock)).toPruningFilterPredicate(
                    schema,
                    Map.of(),
                    Set.of("src_ip"),
                    Map.of("src_ip", new String[] { "src_ip" })
                )
            );
            Expression orAnd = new Or(
                Source.EMPTY,
                new And(Source.EMPTY, new GreaterThanOrEqual(Source.EMPTY, id, lit(0L, DataType.LONG), null), singleBlock),
                new Equals(Source.EMPTY, label, lit(new BytesRef("web"), DataType.KEYWORD), null)
            );
            ParquetPushedExpressions orAndPushed = new ParquetPushedExpressions(List.of(orAnd));
            assertEquals(
                FilterApi.or(
                    FilterApi.and(
                        FilterApi.gtEq(FilterApi.longColumn("id"), 0L),
                        FilterApi.and(FilterApi.gtEq(ipCol, lo10), FilterApi.ltEq(ipCol, hi10))
                    ),
                    FilterApi.eq(FilterApi.binaryColumn("label"), Binary.fromString("web"))
                ),
                orAndPushed.toFilterPredicate(schema)
            );
            assertEquals(Set.of("src_ip", "id", "label"), orAndPushed.predicateColumnNames());
        }

        // Unsupported FLBA lengths / DECIMAL annotations / list / repeated decline
        for (MessageType badSchema : List.of(
            Types.buildMessage().optional(FIXED_LEN_BYTE_ARRAY).length(8).named("src_ip").named("test"),
            Types.buildMessage().optional(FIXED_LEN_BYTE_ARRAY).length(16).as(decimalType(0, 38)).named("src_ip").named("test"),
            Types.buildMessage().optional(FIXED_LEN_BYTE_ARRAY).length(4).as(decimalType(0, 9)).named("src_ip").named("test"),
            Types.buildMessage()
                .optionalList()
                .element(Types.optional(FIXED_LEN_BYTE_ARRAY).length(16).named("element"))
                .named("src_ip")
                .named("test"),
            Types.buildMessage().repeated(FIXED_LEN_BYTE_ARRAY).length(16).named("src_ip").named("test")
        )) {
            assertNull(predicateFor(badSchema, new Equals(Source.EMPTY, srcIp, lit(ip1, DataType.IP), null)));
            assertNull(
                predicateFor(badSchema, new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("10.0.0.0/8"), DataType.KEYWORD))))
            );
        }
    }

    public void testRawBinaryIpFlba4FilterAndCidrPushdown() {
        MessageType schema = Types.buildMessage()
            .optional(INT64)
            .named("id")
            .optional(FIXED_LEN_BYTE_ARRAY)
            .length(4)
            .named("src_ip")
            .optional(BINARY)
            .as(stringType())
            .named("label")
            .named("test");
        Attribute srcIp = attr("src_ip", DataType.IP);
        Attribute id = attr("id", DataType.LONG);
        var ipCol = FilterApi.binaryColumn("src_ip");

        BytesRef v4Low = StringUtils.parseIP("10.0.0.1");
        BytesRef v4HighBit = StringUtils.parseIP("192.168.1.1");
        BytesRef v6Only = StringUtils.parseIP("2001:db8::1");
        Binary b4Low = Binary.fromConstantByteArray(Arrays.copyOfRange(v4Low.bytes, v4Low.offset + 12, v4Low.offset + 16));
        Binary b4High = Binary.fromConstantByteArray(Arrays.copyOfRange(v4HighBit.bytes, v4HighBit.offset + 12, v4HighBit.offset + 16));

        List<Map.Entry<Expression, FilterPredicate>> flba4Cases = List.of(
            Map.entry(new Equals(Source.EMPTY, srcIp, lit(v4HighBit, DataType.IP), null), FilterApi.eq(ipCol, b4High)),
            Map.entry(new NotEquals(Source.EMPTY, srcIp, lit(v4Low, DataType.IP), null), FilterApi.notEq(ipCol, b4Low)),
            Map.entry(new GreaterThan(Source.EMPTY, srcIp, lit(v4Low, DataType.IP), null), FilterApi.gt(ipCol, b4Low)),
            Map.entry(new GreaterThanOrEqual(Source.EMPTY, srcIp, lit(v4HighBit, DataType.IP), null), FilterApi.gtEq(ipCol, b4High)),
            Map.entry(new LessThan(Source.EMPTY, srcIp, lit(v4HighBit, DataType.IP), null), FilterApi.lt(ipCol, b4High)),
            Map.entry(new LessThanOrEqual(Source.EMPTY, srcIp, lit(v4Low, DataType.IP), null), FilterApi.ltEq(ipCol, b4Low)),
            Map.entry(new IsNull(Source.EMPTY, srcIp), FilterApi.eq(ipCol, null)),
            Map.entry(new IsNotNull(Source.EMPTY, srcIp), FilterApi.notEq(ipCol, null)),
            Map.entry(new Not(Source.EMPTY, new IsNotNull(Source.EMPTY, srcIp)), FilterApi.eq(ipCol, null))
        );
        for (var c : flba4Cases) {
            assertEquals(c.getValue(), predicateFor(schema, c.getKey()));
        }

        // Pure-IPv6 literals decline (including under NOT)
        for (Expression v6Expr : List.of(
            new Equals(Source.EMPTY, srcIp, lit(v6Only, DataType.IP), null),
            new LessThan(Source.EMPTY, srcIp, lit(v6Only, DataType.IP), null),
            new Not(Source.EMPTY, new Equals(Source.EMPTY, srcIp, lit(v6Only, DataType.IP), null)),
            new Not(Source.EMPTY, new LessThan(Source.EMPTY, srcIp, lit(v6Only, DataType.IP), null))
        )) {
            assertNull(predicateFor(schema, v6Expr));
        }

        // IN: all-IPv4, mixed IPv4 + pure-IPv6, all-pure-IPv6, and NOT(...) guards
        Expression allV4In = new In(Source.EMPTY, srcIp, List.of(lit(v4Low, DataType.IP), lit(v4HighBit, DataType.IP)));
        assertEquals(FilterApi.in(ipCol, Set.of(b4Low, b4High)), predicateFor(schema, allV4In));
        assertEquals(FilterApi.not(FilterApi.in(ipCol, Set.of(b4Low, b4High))), predicateFor(schema, new Not(Source.EMPTY, allV4In)));

        Expression mixedIn = new In(Source.EMPTY, srcIp, List.of(lit(v4HighBit, DataType.IP), lit(v6Only, DataType.IP)));
        assertEquals(FilterApi.in(ipCol, Set.of(b4High)), predicateFor(schema, mixedIn));
        assertNull(predicateFor(schema, new Not(Source.EMPTY, mixedIn)));

        Expression pureV6In = new In(Source.EMPTY, srcIp, List.of(lit(v6Only, DataType.IP)));
        assertNull(predicateFor(schema, pureV6In));
        assertNull(predicateFor(schema, new Not(Source.EMPTY, pureV6In)));

        // CIDR_MATCH clipped to 4-byte IPv4, wide list declined, zero-overlap under AND/OR
        assertEquals(
            FilterApi.and(
                FilterApi.gtEq(ipCol, Binary.fromConstantByteArray(new byte[] { (byte) 192, (byte) 168, 0, 0 })),
                FilterApi.ltEq(ipCol, Binary.fromConstantByteArray(new byte[] { (byte) 192, (byte) 168, (byte) 255, (byte) 255 }))
            ),
            predicateFor(schema, new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("192.168.0.0/16"), DataType.KEYWORD))))
        );
        assertEquals(
            FilterApi.eq(ipCol, b4High),
            predicateFor(schema, new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("192.168.1.1"), DataType.KEYWORD))))
        );
        assertEquals(
            FilterApi.and(
                FilterApi.gtEq(ipCol, Binary.fromConstantByteArray(new byte[] { 10, 0, 0, 0 })),
                FilterApi.ltEq(ipCol, Binary.fromConstantByteArray(new byte[] { 10, (byte) 255, (byte) 255, (byte) 255 }))
            ),
            predicateFor(
                schema,
                new CIDRMatch(
                    Source.EMPTY,
                    srcIp,
                    List.of(lit(new BytesRef("2001:db8::/32"), DataType.KEYWORD), lit(new BytesRef("10.0.0.0/8"), DataType.KEYWORD))
                )
            )
        );
        assertEquals(
            FilterApi.and(
                FilterApi.gtEq(ipCol, Binary.fromConstantByteArray(new byte[] { 0, 0, 0, 0 })),
                FilterApi.ltEq(ipCol, Binary.fromConstantByteArray(new byte[] { (byte) 255, (byte) 255, (byte) 255, (byte) 255 }))
            ),
            predicateFor(schema, new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("::/0"), DataType.KEYWORD))))
        );
        assertNull(predicateFor(schema, disjointCidrExpr(srcIp, 512)));
        assertNull(
            predicateFor(
                schema,
                new Not(Source.EMPTY, new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("10.0.0.0/8"), DataType.KEYWORD))))
            )
        );

        // Zero-overlap FLBA(4) CIDR: AND keeps sibling, OR declines whole OR
        Expression zeroOverlap = new CIDRMatch(Source.EMPTY, srcIp, List.of(lit(new BytesRef("2001:db8::/32"), DataType.KEYWORD)));
        Expression idGeZero = new GreaterThanOrEqual(Source.EMPTY, id, lit(0L, DataType.LONG), null);
        assertNull(predicateFor(schema, zeroOverlap));
        ParquetPushedExpressions andZeroOverlap = new ParquetPushedExpressions(List.of(new And(Source.EMPTY, idGeZero, zeroOverlap)));
        assertEquals(FilterApi.gtEq(FilterApi.longColumn("id"), 0L), andZeroOverlap.toFilterPredicate(schema));
        assertEquals(Set.of("src_ip", "id"), andZeroOverlap.predicateColumnNames());
        assertNull(predicateFor(schema, new Or(Source.EMPTY, idGeZero, zeroOverlap)));
        assertNull(
            predicateFor(
                schema,
                new Or(
                    Source.EMPTY,
                    eq("label", DataType.KEYWORD, new BytesRef("web")),
                    new And(
                        Source.EMPTY,
                        zeroOverlap,
                        new WildcardLike(Source.EMPTY, attr("label", DataType.KEYWORD), new WildcardPattern("w*"))
                    )
                )
            )
        );
    }

    private static Expression disjointCidrExpr(Attribute srcIp, int count) {
        List<Expression> blocks = new java.util.ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int third = (i * 2) & 0xFF;
            int second = (i * 2) >>> 8;
            blocks.add(lit(new BytesRef("10." + second + "." + third + ".0/24"), DataType.KEYWORD));
        }
        return new CIDRMatch(Source.EMPTY, srcIp, blocks);
    }

    public void testEvaluateExpressionsCachesYesPushability() {
        Expression wl = new WildcardLike(Source.EMPTY, attr("label", DataType.KEYWORD), new WildcardPattern("abc*"));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(wl));
        List<String> warnings = new java.util.ArrayList<>();
        try (var builder = blockFactory.newBytesRefBlockBuilder(2)) {
            builder.appendBytesRef(new BytesRef("abc1"));
            builder.appendBytesRef(new BytesRef("xyz2"));
            try (Block block = builder.build()) {
                WordMask mask = new WordMask();
                pushed.evaluateExpressions(List.of(wl), Map.of("label", block), 2, mask, null, warnings::add);
                assertEquals(1, pushed.yesPushabilityComputationsForTesting());
                assertTrue(mask.get(0));
                assertFalse(mask.get(1));

                pushed.evaluateExpressions(List.of(wl), Map.of("label", block), 2, mask, null, warnings::add);
                assertEquals(1, pushed.yesPushabilityComputationsForTesting());
            }
        }
    }
}
