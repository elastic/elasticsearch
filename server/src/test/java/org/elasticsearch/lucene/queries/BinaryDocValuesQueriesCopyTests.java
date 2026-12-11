/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.queries;

import org.apache.lucene.search.Query;
import org.apache.lucene.tests.util.RamUsageTester;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.index.mapper.BinaryDocValuesFormat;
import org.elasticsearch.index.mapper.RangeType;
import org.elasticsearch.test.ESTestCase;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.function.BiFunction;

import static org.hamcrest.Matchers.lessThan;

public class BinaryDocValuesQueriesCopyTests extends ESTestCase {

    private static final int BACKING_SIZE = 1 << 20;
    private static final long MAX_RETAINED_BYTES = 64 * 1024;

    /** Returns a term sliced out of a large array, so a query that keeps it also keeps the whole array. */
    private static BytesRef slice(byte[] backing, int offset, byte... content) {
        System.arraycopy(content, 0, backing, offset, content.length);
        return new BytesRef(backing, offset, content.length);
    }

    private static BytesRef slice(byte[] backing, int offset, String content) {
        return slice(backing, offset, content.getBytes(StandardCharsets.UTF_8));
    }

    /** Changes the caller's bytes, offset and length. */
    private static void scramble(BytesRef caller) {
        Arrays.fill(caller.bytes, (byte) 'z');
        caller.offset += 1;
        caller.length += 3;
    }

    private static void assertSameAsIndependent(Query query, Query independent) {
        assertEquals(independent, query);
        assertEquals(independent.hashCode(), query.hashCode());
        assertThat(RamUsageTester.ramUsed(query), lessThan(MAX_RETAINED_BYTES));
    }

    public void testScanningTermQuery() {
        final BytesRef caller = slice(new byte[BACKING_SIZE], randomIntBetween(0, 1000), "abcd");
        final BinaryDocValuesFormat format = BinaryDocValuesFormat.SEPARATE_COUNT;
        final ScanningBinaryDocValuesTermQuery query = new ScanningBinaryDocValuesTermQuery("f", caller, format);
        final ScanningBinaryDocValuesTermQuery expected = new ScanningBinaryDocValuesTermQuery("f", new BytesRef("abcd"), format);
        scramble(caller);
        assertSameAsIndependent(query, expected);
        assertTrue(query.matcher.test(new BytesRef("abcd")));
        assertFalse(query.matcher.test(new BytesRef("zzzz")));
    }

    public void testKeyedTermQuery() {
        final BytesRef caller = slice(new byte[BACKING_SIZE], randomIntBetween(0, 1000), "k\0v");
        final KeyedArrayOrderInlineNullTermQuery query = new KeyedArrayOrderInlineNullTermQuery("f", caller);
        final KeyedArrayOrderInlineNullTermQuery expected = new KeyedArrayOrderInlineNullTermQuery("f", new BytesRef("k\0v"));
        scramble(caller);
        assertSameAsIndependent(query, expected);
        assertTrue(query.matcher.test(new BytesRef("k\0v")));
        assertFalse(query.matcher.test(new BytesRef("zzz")));
    }

    public void testKeyedPrefixQuery() {
        final BytesRef caller = slice(new byte[BACKING_SIZE], randomIntBetween(0, 1000), "k\0");
        final KeyedArrayOrderInlineNullPrefixQuery query = new KeyedArrayOrderInlineNullPrefixQuery("f", caller);
        final KeyedArrayOrderInlineNullPrefixQuery expected = new KeyedArrayOrderInlineNullPrefixQuery("f", new BytesRef("k\0"));
        scramble(caller);
        assertSameAsIndependent(query, expected);
        assertTrue(query.matcher.test(new BytesRef("k\0value")));
        assertFalse(query.matcher.test(new BytesRef("zzzzz")));
    }

    public void testContainsTermQuery() {
        final BytesRef caller = slice(new byte[BACKING_SIZE], randomIntBetween(0, 1000), "mid");
        final BinaryDocValuesFormat format = BinaryDocValuesFormat.SEPARATE_COUNT;
        final BinaryDocValuesContainsTermQuery query = new BinaryDocValuesContainsTermQuery("f", caller, format);
        final BinaryDocValuesContainsTermQuery expected = new BinaryDocValuesContainsTermQuery("f", new BytesRef("mid"), format);
        scramble(caller);
        assertSameAsIndependent(query, expected);
        assertTrue(query.matcher.test(new BytesRef("a-mid-b")));
        assertFalse(query.matcher.test(new BytesRef("zzzzzzz")));
    }

    public void testScanningRangeQuery() {
        final BinaryDocValuesFormat format = BinaryDocValuesFormat.SEPARATE_COUNT;
        for (int shape = 0; shape < 4; shape++) {
            final boolean hasLower = (shape & 1) == 0;
            final boolean hasUpper = (shape & 2) == 0;
            final byte[] backing = new byte[BACKING_SIZE];
            final BytesRef lower = hasLower ? slice(backing, randomIntBetween(0, 1000), "bb") : null;
            final BytesRef upper = hasUpper ? slice(backing, randomIntBetween(2000, 3000), "dd") : null;
            final boolean includeLower = randomBoolean();
            final boolean includeUpper = randomBoolean();
            final ScanningBinaryDocValuesRangeQuery query = new ScanningBinaryDocValuesRangeQuery(
                "f",
                lower,
                upper,
                includeLower,
                includeUpper,
                format
            );
            final ScanningBinaryDocValuesRangeQuery expected = new ScanningBinaryDocValuesRangeQuery(
                "f",
                hasLower ? new BytesRef("bb") : null,
                hasUpper ? new BytesRef("dd") : null,
                includeLower,
                includeUpper,
                format
            );
            if (hasLower) {
                scramble(lower);
            }
            if (hasUpper) {
                scramble(upper);
            }
            assertSameAsIndependent(query, expected);
            assertTrue(query.matcher.test(new BytesRef("cc")));
            assertEquals(hasLower == false || includeLower, query.matcher.test(new BytesRef("bb")));
            assertEquals(hasUpper == false || includeUpper, query.matcher.test(new BytesRef("dd")));
            assertEquals(hasLower == false, query.matcher.test(new BytesRef("aa")));
            assertEquals(hasUpper == false, query.matcher.test(new BytesRef("ee")));
        }
    }

    public void testBinaryDocValuesRangeQuery() {
        final BiFunction<BytesRef, BytesRef, Query> build = (from, to) -> new BinaryDocValuesRangeQuery(
            "f",
            BinaryDocValuesRangeQuery.QueryType.WITHIN,
            RangeType.LengthType.VARIABLE,
            from,
            to,
            1L,
            2L
        );
        for (int shape = 0; shape < 4; shape++) {
            final boolean hasFrom = (shape & 1) == 0;
            final boolean hasTo = (shape & 2) == 0;
            final byte[] backing = new byte[BACKING_SIZE];
            final BytesRef from = hasFrom ? slice(backing, randomIntBetween(0, 1000), (byte) 1, (byte) 2, (byte) 3, (byte) 4) : null;
            final BytesRef to = hasTo ? slice(backing, randomIntBetween(2000, 3000), (byte) 5, (byte) 6, (byte) 7, (byte) 8) : null;
            final Query query = build.apply(from, to);
            final Query expected = build.apply(
                hasFrom ? new BytesRef(new byte[] { 1, 2, 3, 4 }) : null,
                hasTo ? new BytesRef(new byte[] { 5, 6, 7, 8 }) : null
            );
            if (hasFrom) {
                scramble(from);
            }
            if (hasTo) {
                scramble(to);
            }
            assertSameAsIndependent(query, expected);
        }
    }

    public void testXSortedSetRangeQuery() {
        for (int shape = 0; shape < 4; shape++) {
            final boolean hasLower = (shape & 1) == 0;
            final boolean hasUpper = (shape & 2) == 0;
            final byte[] backing = new byte[BACKING_SIZE];
            final BytesRef lower = hasLower ? slice(backing, randomIntBetween(0, 1000), "bb") : null;
            final BytesRef upper = hasUpper ? slice(backing, randomIntBetween(2000, 3000), "dd") : null;
            final boolean includeLower = randomBoolean();
            final boolean includeUpper = randomBoolean();
            final Query query = XSortedSetDocValuesRangeQuery.newSlowRangeQuery("f", lower, upper, includeLower, includeUpper);
            final Query expected = XSortedSetDocValuesRangeQuery.newSlowRangeQuery(
                "f",
                hasLower ? new BytesRef("bb") : null,
                hasUpper ? new BytesRef("dd") : null,
                includeLower,
                includeUpper
            );
            if (hasLower) {
                scramble(lower);
            }
            if (hasUpper) {
                scramble(upper);
            }
            assertSameAsIndependent(query, expected);
        }
    }

    public void testXSortedSetExactQuery() {
        final BytesRef caller = slice(new byte[BACKING_SIZE], randomIntBetween(0, 1000), "abcd");
        final Query query = XSortedSetDocValuesRangeQuery.newSlowExactQuery("f", caller);
        final Query expected = XSortedSetDocValuesRangeQuery.newSlowExactQuery("f", new BytesRef("abcd"));
        scramble(caller);
        assertSameAsIndependent(query, expected);
    }
}
