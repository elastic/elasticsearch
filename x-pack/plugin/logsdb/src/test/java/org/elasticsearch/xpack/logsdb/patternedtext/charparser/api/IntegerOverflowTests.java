/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.api;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.EncodingType;
import org.junit.BeforeClass;

import java.util.List;

/**
 * Numeric arguments must not silently wrap.
 *
 * <p>The digit accumulator was an {@code int}, so any value above {@link Integer#MAX_VALUE} wrapped and
 * the parser reported a number that was not in the input at all — {@code 4294967296} became {@code 0},
 * and real HDFS data was affected: {@code 200811092030} became {@code -1052370882} and the block id
 * {@code blk_-1608999687919862906} became {@code 97680262}. Nothing threw; the value was simply wrong,
 * which is worse than a parse failure because it corrupts data silently.
 *
 * <p>Values are read through {@link Number#longValue()} so these tests do not depend on whether the
 * argument's boxed type is {@code Integer} or {@code Long}.
 */
public class IntegerOverflowTests extends ESTestCase {

    private static Parser parser;

    @BeforeClass
    public static void setUpParser() {
        parser = ParserFactory.createParser();
    }

    /** The single numeric argument of a message, as a long. */
    private long soleNumericValue(String message) throws ParseException {
        List<Argument<?>> args = parser.parse(message);
        assertEquals("expected exactly one argument for [" + message + "], got " + args, 1, args.size());
        Argument<?> arg = args.get(0);
        assertEquals("expected an INTEGER argument for [" + message + "]", EncodingType.INTEGER, arg.type());
        assertThat(arg.value(), org.hamcrest.Matchers.instanceOf(Number.class));
        return ((Number) arg.value()).longValue();
    }

    public void testIntMaxValueIsExact() throws ParseException {
        assertEquals(2147483647L, soleNumericValue("2147483647"));
    }

    public void testJustAboveIntMaxValueDoesNotWrap() throws ParseException {
        assertEquals(2147483648L, soleNumericValue("2147483648"));
    }

    public void testPowerOfTwoThirtyTwoDoesNotBecomeZero() throws ParseException {
        assertEquals(4294967296L, soleNumericValue("4294967296"));
    }

    public void testHdfsJobIdentifierIsExact() throws ParseException {
        // From hdfs_full.log: job_200811092030_0001 - the 12-digit field wrapped negative.
        assertEquals(200811092030L, soleNumericValue("200811092030"));
    }

    public void testLongMaxValueIsExact() throws ParseException {
        assertEquals(Long.MAX_VALUE, soleNumericValue("9223372036854775807"));
    }

    /**
     * Known limitation: {@link Long#MIN_VALUE} is not representable. Digits are accumulated as a
     * positive magnitude and the sign is applied at sub-token finalization, so the magnitude
     * 9223372036854775808 exceeds {@code Long.MAX_VALUE} and is rejected as out of range. Supporting it
     * would mean accumulating negatively, but the running value is consumed mid-parse as a positive
     * number (small-integer bitmask lookup, timestamp components), so that is a larger change.
     *
     * <p>What matters is upheld: it is not reported as a wrong number.
     */
    public void testLongMinValueIsNotReportedAsAWrongNumber() throws ParseException {
        String message = "-9223372036854775808";
        for (Argument<?> arg : parser.parse(message)) {
            if (arg.type() == EncodingType.INTEGER) {
                fail("Long.MIN_VALUE was reported as INTEGER " + arg.value() + ", which would be a wrapped value");
            }
        }
        // one below the limit is fine, so the boundary is where it is claimed to be
        assertEquals(-9223372036854775807L, soleNumericValue("-9223372036854775807"));
    }

    public void testNegativeBeyondIntRangeIsExact() throws ParseException {
        assertEquals(-1608999687919862906L, soleNumericValue("-1608999687919862906"));
    }

    public void testHdfsBlockIdIsExact() throws ParseException {
        // From hdfs_full.log. 'blk_' is a literal prefix; the sub-token after it is the number.
        List<Argument<?>> args = parser.parse("blk_-1608999687919862906");
        assertEquals(1, args.size());
        assertEquals(EncodingType.INTEGER, args.get(0).type());
        assertEquals(-1608999687919862906L, ((Number) args.get(0).value()).longValue());
    }

    public void testValueTooLargeForLongIsNotReportedAsANumber() throws ParseException {
        // 21 digits cannot be represented. The parser must not report a wrapped value; degrading to a
        // keyword argument (or emitting none) is acceptable, silently reporting a wrong number is not.
        String message = "123456789012345678901";
        List<Argument<?>> args = parser.parse(message);
        for (Argument<?> arg : args) {
            if (arg.type() == EncodingType.INTEGER) {
                fail("value beyond long range was reported as INTEGER " + arg.value() + " for [" + message + "]");
            }
        }
    }

    public void testRandomLongsRoundTripExactly() throws ParseException {
        for (int i = 0; i < 500; i++) {
            long expected = randomLong();
            // Long.MIN_VALUE has no positive counterpart; its own test covers it.
            if (expected == Long.MIN_VALUE) {
                continue;
            }
            assertEquals(expected, soleNumericValue(Long.toString(expected)));
        }
    }

    public void testValuesAroundTheIntBoundaryRoundTripExactly() throws ParseException {
        for (long base : new long[] { Integer.MAX_VALUE, Integer.MIN_VALUE, 1L << 32, -(1L << 32) }) {
            for (long delta = -2; delta <= 2; delta++) {
                long expected = base + delta;
                assertEquals(expected, soleNumericValue(Long.toString(expected)));
            }
        }
    }
}
