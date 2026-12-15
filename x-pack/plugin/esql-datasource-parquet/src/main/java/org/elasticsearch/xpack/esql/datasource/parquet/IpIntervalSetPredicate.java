/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.filter2.predicate.Statistics;
import org.apache.parquet.filter2.predicate.UserDefinedPredicate;
import org.apache.parquet.io.api.Binary;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.util.StringUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

/**
 * {@link UserDefinedPredicate} over string-backed Parquet {@code BINARY} columns declared as ES|QL
 * {@code ip}, matching dictionary entries against a sorted set of 16-byte points, a single
 * inclusive/exclusive bound, or a merged union of closed 16-byte intervals via
 * {@link StringUtils#parseIP(String)}.
 */
final class IpIntervalSetPredicate extends UserDefinedPredicate<Binary> implements java.io.Serializable {

    private static final int IP_BYTES = 16;

    @Nullable
    private final byte[][] points;
    @Nullable
    private final byte[] bound;
    private final boolean isLower;
    private final boolean inclusive;
    @Nullable
    private final byte[][] lo;
    @Nullable
    private final byte[][] hi;

    private IpIntervalSetPredicate(
        @Nullable byte[][] points,
        @Nullable byte[] bound,
        boolean isLower,
        boolean inclusive,
        @Nullable byte[][] lo,
        @Nullable byte[][] hi
    ) {
        this.points = points;
        this.bound = bound;
        this.isLower = isLower;
        this.inclusive = inclusive;
        this.lo = lo;
        this.hi = hi;
    }

    /** Creates a sorted point-set predicate matching any 16-byte entry in {@code rawPoints}. */
    static IpIntervalSetPredicate points(byte[]... rawPoints) {
        if (rawPoints == null || rawPoints.length == 0) {
            throw new IllegalArgumentException("Expected non-empty IP point array");
        }
        byte[][] copy = new byte[rawPoints.length][];
        for (int i = 0; i < rawPoints.length; i++) {
            copy[i] = requireIp16(rawPoints[i]);
        }
        if (copy.length > 1) {
            Arrays.sort(copy, (a, b) -> Arrays.compareUnsigned(a, 0, IP_BYTES, b, 0, IP_BYTES));
        }
        return new IpIntervalSetPredicate(copy, null, false, false, null, null);
    }

    /** Creates a single-bound predicate comparing normalized 16-byte addresses against {@code ip16}. */
    static IpIntervalSetPredicate bound(byte[] ip16, boolean isLower, boolean inclusive) {
        return new IpIntervalSetPredicate(null, requireIp16(ip16), isLower, inclusive, null, null);
    }

    /**
     * Creates a predicate over the union of closed intervals {@code [lo_0, hi_0, lo_1, hi_1, ...]}.
     * Overlapping and adjacent intervals are sorted and merged.
     */
    static IpIntervalSetPredicate of(byte[][] loHiPairs) {
        if (loHiPairs == null || loHiPairs.length < 2 || (loHiPairs.length & 1) != 0) {
            throw new IllegalArgumentException("Expected non-empty even-length [lo, hi] pairs");
        }
        int count = loHiPairs.length / 2;
        byte[][][] pairs = new byte[count][2][];
        for (int i = 0; i < count; i++) {
            byte[] l = requireIp16(loHiPairs[2 * i]);
            byte[] h = requireIp16(loHiPairs[2 * i + 1]);
            if (Arrays.compareUnsigned(l, 0, IP_BYTES, h, 0, IP_BYTES) > 0) {
                throw new IllegalArgumentException("Interval lower bound exceeds upper bound at index " + i);
            }
            pairs[i][0] = l;
            pairs[i][1] = h;
        }
        Arrays.sort(pairs, (a, b) -> {
            int cmp = Arrays.compareUnsigned(a[0], 0, IP_BYTES, b[0], 0, IP_BYTES);
            return cmp != 0 ? cmp : Arrays.compareUnsigned(a[1], 0, IP_BYTES, b[1], 0, IP_BYTES);
        });
        List<byte[]> mergedLo = new ArrayList<>(count);
        List<byte[]> mergedHi = new ArrayList<>(count);
        byte[] curLo = pairs[0][0];
        byte[] curHi = pairs[0][1];
        for (int i = 1; i < count; i++) {
            byte[] nextLo = pairs[i][0];
            byte[] nextHi = pairs[i][1];
            if (isOverlappingOrAdjacent(curHi, nextLo)) {
                if (Arrays.compareUnsigned(nextHi, 0, IP_BYTES, curHi, 0, IP_BYTES) > 0) {
                    curHi = nextHi;
                }
            } else {
                mergedLo.add(curLo);
                mergedHi.add(curHi);
                curLo = nextLo;
                curHi = nextHi;
            }
        }
        mergedLo.add(curLo);
        mergedHi.add(curHi);
        return new IpIntervalSetPredicate(null, null, false, false, mergedLo.toArray(byte[][]::new), mergedHi.toArray(byte[][]::new));
    }

    private static boolean isOverlappingOrAdjacent(byte[] curHi, byte[] nextLo) {
        if (Arrays.compareUnsigned(nextLo, 0, IP_BYTES, curHi, 0, IP_BYTES) <= 0) {
            return true;
        }
        int carry = 1;
        for (int i = IP_BYTES - 1; i >= 0; i--) {
            int sum = (curHi[i] & 0xFF) + carry;
            if ((byte) sum != nextLo[i]) {
                return false;
            }
            carry = sum >>> 8;
        }
        return carry == 0;
    }

    static boolean isAll(byte[] ip16, byte b) {
        for (byte x : ip16) {
            if (x != b) {
                return false;
            }
        }
        return true;
    }

    @Nullable
    static byte[] extractIpBytes(@Nullable Object value) {
        if (value instanceof BytesRef br && br.length == IP_BYTES) {
            return Arrays.copyOfRange(br.bytes, br.offset, br.offset + IP_BYTES);
        }
        return null;
    }

    private static byte[] requireIp16(byte[] ip16) {
        if (ip16 == null || ip16.length != IP_BYTES) {
            throw new IllegalArgumentException("Expected 16-byte IP address");
        }
        return Arrays.copyOf(ip16, IP_BYTES);
    }

    @Override
    public boolean keep(@Nullable Binary value) {
        if (value == null) {
            return false;
        }
        final BytesRef parsed;
        try {
            parsed = StringUtils.parseIP(value.toStringUsingUTF8());
        } catch (IllegalArgumentException e) {
            return false;
        }
        return contains(parsed.bytes, parsed.offset);
    }

    private boolean contains(byte[] addr, int offset) {
        if (points != null) {
            int low = 0;
            int high = points.length - 1;
            while (low <= high) {
                int mid = (low + high) >>> 1;
                int cmp = Arrays.compareUnsigned(points[mid], 0, IP_BYTES, addr, offset, offset + IP_BYTES);
                if (cmp < 0) {
                    low = mid + 1;
                } else if (cmp > 0) {
                    high = mid - 1;
                } else {
                    return true;
                }
            }
            return false;
        }
        if (lo != null) {
            int low = 0;
            int high = lo.length - 1;
            while (low <= high) {
                int mid = (low + high) >>> 1;
                int cmp = Arrays.compareUnsigned(lo[mid], 0, IP_BYTES, addr, offset, offset + IP_BYTES);
                if (cmp <= 0) {
                    low = mid + 1;
                } else {
                    high = mid - 1;
                }
            }
            return high >= 0 && Arrays.compareUnsigned(addr, offset, offset + IP_BYTES, hi[high], 0, IP_BYTES) <= 0;
        }
        int cmp = Arrays.compareUnsigned(addr, offset, offset + IP_BYTES, bound, 0, IP_BYTES);
        return isLower ? (inclusive ? cmp >= 0 : cmp > 0) : (inclusive ? cmp <= 0 : cmp < 0);
    }

    int intervalCount() {
        return lo != null ? lo.length : 0;
    }

    @Override
    public boolean canDrop(Statistics<Binary> statistics) {
        return false;
    }

    @Override
    public boolean inverseCanDrop(Statistics<Binary> statistics) {
        return false;
    }

    @Override
    public boolean acceptsNullValue() {
        return false;
    }

    @Override
    public String toString() {
        if (lo != null) {
            return "IpIntervalSetPredicate[intervals=" + lo.length + "]";
        }
        return "IpIntervalSetPredicate["
            + (points != null
                ? "points=" + points.length
                : (isLower ? (inclusive ? ">=" : ">") : (inclusive ? "<=" : "<")) + HexFormat.of().formatHex(bound))
            + "]";
    }
}
