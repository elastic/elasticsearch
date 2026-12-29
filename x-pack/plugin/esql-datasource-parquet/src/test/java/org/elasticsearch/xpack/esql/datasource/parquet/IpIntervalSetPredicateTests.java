/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.filter2.predicate.Statistics;
import org.apache.parquet.io.api.Binary;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.util.StringUtils;

/**
 * Unit tests for {@link IpIntervalSetPredicate}.
 */
public class IpIntervalSetPredicateTests extends ESTestCase {

    private static byte[] ip(String text) {
        byte[] bytes = IpIntervalSetPredicate.extractIpBytes(StringUtils.parseIP(text));
        assertNotNull(bytes);
        return bytes;
    }

    private static Binary bin(String text) {
        return Binary.fromString(text);
    }

    public void testPointAndFlags() {
        IpIntervalSetPredicate pred = IpIntervalSetPredicate.points(ip("10.0.0.1"));
        assertTrue(pred.keep(bin("10.0.0.1")));
        assertTrue(pred.keep(bin("::ffff:10.0.0.1")));
        assertTrue(pred.keep(bin("0:0:0:0:0:ffff:0a00:0001")));
        assertFalse(pred.keep(bin("10.0.0.2")));
        assertFalse(pred.keep(bin("::1")));
        assertFalse(pred.keep(null));
        assertFalse(pred.keep(bin("")));
        assertFalse(pred.keep(bin("AWS Internal")));
        assertFalse(pred.keep(bin("010.0.0.1")));
        assertFalse(pred.keep(Binary.fromConstantByteArray(new byte[] { (byte) 0xFF, (byte) 0xFE, 0x41 })));

        Statistics<Binary> stats = new Statistics<>(bin("0.0.0.0"), bin("255.255.255.255"), Binary::compareTo);
        assertFalse(pred.canDrop(stats));
        assertFalse(pred.inverseCanDrop(stats));
        assertFalse(pred.acceptsNullValue());

        IpIntervalSetPredicate v6 = IpIntervalSetPredicate.points(ip("2001:db8::1"));
        assertTrue(v6.keep(bin("2001:db8::1")));
        assertTrue(v6.keep(bin("2001:DB8::1")));
        assertTrue(v6.keep(bin("2001:0db8:0000:0000:0000:0000:0000:0001")));

        IpIntervalSetPredicate loopback = IpIntervalSetPredicate.points(ip("::1"));
        assertTrue(loopback.keep(bin("::1")));
        assertTrue(loopback.keep(bin("0:0::1")));
    }

    public void testPointsSortingUnsignedOrderAndLargeSet() {
        IpIntervalSetPredicate sorted = IpIntervalSetPredicate.points(ip("2001:db8::1"), ip("10.0.0.1"), ip("::1"), ip("10.0.0.1"));
        assertTrue(sorted.keep(bin("0:0::1")));
        assertTrue(sorted.keep(bin("::ffff:10.0.0.1")));
        assertTrue(sorted.keep(bin("2001:DB8::1")));
        assertFalse(sorted.keep(bin("10.0.0.2")));
        assertTrue(sorted.toString().contains("intervals=4"));

        byte[][] many = new byte[500][];
        for (int i = 0; i < 500; i++) {
            many[i] = ip("172.16." + (i / 256) + "." + (i % 256));
        }
        IpIntervalSetPredicate large = IpIntervalSetPredicate.points(many);
        assertTrue(large.keep(bin("172.16.0.0")));
        assertTrue(large.keep(bin("::ffff:172.16.1.243")));
        assertFalse(large.keep(bin("172.16.2.0")));
    }

    public void testSingleBoundComparisonsAndBoundaries() {
        IpIntervalSetPredicate gt = IpIntervalSetPredicate.bound(ip("10.0.0.1"), true, false);
        assertFalse(gt.keep(bin("10.0.0.1")));
        assertTrue(gt.keep(bin("10.0.0.2")));
        assertFalse(gt.keep(bin("::1")));

        IpIntervalSetPredicate gte = IpIntervalSetPredicate.bound(ip("10.0.0.1"), true, true);
        assertTrue(gte.keep(bin("::ffff:10.0.0.1")));
        assertTrue(gte.keep(bin("2001:db8::1")));
        assertFalse(gte.keep(bin("10.0.0.0")));

        IpIntervalSetPredicate lt = IpIntervalSetPredicate.bound(ip("10.0.0.1"), false, false);
        assertTrue(lt.keep(bin("::1")));
        assertFalse(lt.keep(bin("10.0.0.1")));

        IpIntervalSetPredicate lte = IpIntervalSetPredicate.bound(ip("10.0.0.1"), false, true);
        assertTrue(lte.keep(bin("::ffff:10.0.0.1")));
        assertFalse(lte.keep(bin("10.0.0.2")));
        assertTrue(lte.toString().contains(".."));

        IpIntervalSetPredicate empty = IpIntervalSetPredicate.empty();
        assertFalse(empty.keep(bin("::")));
        assertFalse(empty.keep(bin("10.0.0.1")));
        assertFalse(empty.keep(bin("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff")));
        assertTrue(empty.toString().contains("empty"));

        // Exclusive bounds past MIN/MAX yield empty predicates
        IpIntervalSetPredicate ltMin = IpIntervalSetPredicate.bound(ip("::"), false, false);
        assertFalse(ltMin.keep(bin("::")));
        IpIntervalSetPredicate gtMax = IpIntervalSetPredicate.bound(ip("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"), true, false);
        assertFalse(gtMax.keep(bin("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff")));

        assertNull(IpIntervalSetPredicate.decrement(ip("::")));
        assertArrayEquals(ip("::"), IpIntervalSetPredicate.decrement(ip("::1")));
        assertArrayEquals(
            ip("ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffe"),
            IpIntervalSetPredicate.decrement(ip("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"))
        );
        assertNull(IpIntervalSetPredicate.increment(ip("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff")));
        assertArrayEquals(ip("::1"), IpIntervalSetPredicate.increment(ip("::")));
        assertArrayEquals(ip("10.0.1.0"), IpIntervalSetPredicate.increment(ip("10.0.0.255")));
    }

    public void testEmptyPredicateCanDropStatistics() {
        Statistics<Binary> stats = new Statistics<>(bin("0.0.0.0"), bin("255.255.255.255"), Binary::compareTo);
        IpIntervalSetPredicate empty = IpIntervalSetPredicate.empty();
        assertTrue(empty.canDrop(stats));
        assertFalse(empty.inverseCanDrop(stats));

        IpIntervalSetPredicate ltMin = IpIntervalSetPredicate.bound(ip("::"), false, false);
        IpIntervalSetPredicate gtMax = IpIntervalSetPredicate.bound(ip("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"), true, false);
        assertTrue(ltMin.canDrop(stats));
        assertTrue(gtMax.canDrop(stats));

        IpIntervalSetPredicate nonEmpty = IpIntervalSetPredicate.bound(ip("10.0.0.1"), true, true);
        assertFalse(nonEmpty.canDrop(stats));
        assertFalse(nonEmpty.inverseCanDrop(stats));
    }

    public void testExtractIpBytesAndValidation() {
        byte[] backing = new byte[32];
        byte[] expected = ip("2001:db8::42");
        System.arraycopy(expected, 0, backing, 7, 16);
        BytesRef sliced = new BytesRef(backing, 7, 16);

        assertArrayEquals(expected, IpIntervalSetPredicate.extractIpBytes(sliced));
        assertNull(IpIntervalSetPredicate.extractIpBytes(null));
        assertNull(IpIntervalSetPredicate.extractIpBytes("10.0.0.1"));
        assertNull(IpIntervalSetPredicate.extractIpBytes(new BytesRef(new byte[15])));
        assertNull(IpIntervalSetPredicate.extractIpBytes(new BytesRef(new byte[17])));

        expectThrows(IllegalArgumentException.class, () -> IpIntervalSetPredicate.points(new byte[4]));
        expectThrows(IllegalArgumentException.class, () -> IpIntervalSetPredicate.points(new byte[0][]));
        expectThrows(IllegalArgumentException.class, () -> IpIntervalSetPredicate.bound(null, true, true));
        expectThrows(IllegalArgumentException.class, () -> IpIntervalSetPredicate.of(new byte[0][]));
        expectThrows(IllegalArgumentException.class, () -> IpIntervalSetPredicate.of(new byte[][] { ip("10.0.0.1") }));
        expectThrows(IllegalArgumentException.class, () -> IpIntervalSetPredicate.of(new byte[][] { ip("10.0.0.2"), ip("10.0.0.1") }));
    }

    public void testIntervalUnionSortAndMerge() {
        IpIntervalSetPredicate merged = IpIntervalSetPredicate.of(
            new byte[][] {
                ip("192.168.1.0"),
                ip("192.168.1.255"),
                ip("10.0.1.0"),
                ip("10.0.1.0"),
                ip("10.0.0.255"),
                ip("10.0.0.255"),
                ip("10.0.1.5"),
                ip("10.0.1.20"),
                ip("10.0.1.10"),
                ip("10.0.1.30") }
        );
        assertEquals(3, merged.intervalCount());
        assertFalse(merged.keep(bin("10.0.0.254")));
        assertTrue(merged.keep(bin("10.0.0.255")));
        assertTrue(merged.keep(bin("10.0.1.0")));
        assertFalse(merged.keep(bin("10.0.1.1")));
        assertTrue(merged.keep(bin("10.0.1.15")));
        assertTrue(merged.keep(bin("10.0.1.30")));
        assertFalse(merged.keep(bin("10.0.1.31")));
        assertTrue(merged.keep(bin("::ffff:192.168.1.42")));
        assertTrue(merged.toString().contains("intervals=3"));
    }
}
