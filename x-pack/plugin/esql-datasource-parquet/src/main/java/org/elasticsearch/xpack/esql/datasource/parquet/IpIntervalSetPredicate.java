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
 * {@code ip}, matching dictionary entries against sorted closed 16-byte IPv6/IPv4-mapped intervals
 * {@code [lo[i], hi[i]]} via {@link StringUtils#parseIP(String)}.
 */
// FQN required: FilterApi.userDefined requires Serializable, while checkstyle bans importing java.io.Serializable.
final class IpIntervalSetPredicate extends UserDefinedPredicate<Binary> implements java.io.Serializable {

    private static final int IP_BYTES = 16;
    private static final byte[][] EMPTY = new byte[0][];
    private static final byte[] MIN_IP = new byte[IP_BYTES];
    private static final byte[] MAX_IP = filledMaxIp();
    private static final IpIntervalSetPredicate EMPTY_PREDICATE = new IpIntervalSetPredicate(EMPTY, EMPTY);

    private static byte[] filledMaxIp() {
        byte[] max = new byte[IP_BYTES];
        Arrays.fill(max, (byte) 0xFF);
        return max;
    }

    private final byte[][] lo;
    private final byte[][] hi;

    private IpIntervalSetPredicate(byte[][] lo, byte[][] hi) {
        assert lo.length == hi.length;
        this.lo = lo;
        this.hi = hi;
    }

    /** Returns an interval-set predicate that matches no IP address. */
    static IpIntervalSetPredicate empty() {
        return EMPTY_PREDICATE;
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
        return new IpIntervalSetPredicate(copy, copy);
    }

    /** Creates a single-bound predicate comparing normalized 16-byte addresses against {@code ip16}. */
    static IpIntervalSetPredicate bound(byte[] ip16, boolean isLower, boolean inclusive) {
        byte[] b = requireIp16(ip16);
        if (isLower) {
            byte[] start = inclusive ? b : increment(b);
            if (start == null) {
                return empty();
            }
            return new IpIntervalSetPredicate(new byte[][] { start }, new byte[][] { MAX_IP });
        } else {
            byte[] end = inclusive ? b : decrement(b);
            if (end == null) {
                return empty();
            }
            return new IpIntervalSetPredicate(new byte[][] { MIN_IP }, new byte[][] { end });
        }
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
        return new IpIntervalSetPredicate(mergedLo.toArray(byte[][]::new), mergedHi.toArray(byte[][]::new));
    }

    private static boolean isOverlappingOrAdjacent(byte[] curHi, byte[] nextLo) {
        if (Arrays.compareUnsigned(nextLo, 0, IP_BYTES, curHi, 0, IP_BYTES) <= 0) {
            return true;
        }
        byte[] nextAfterCurHi = increment(curHi);
        return nextAfterCurHi != null && Arrays.equals(nextAfterCurHi, nextLo);
    }

    @Nullable
    static byte[] increment(byte[] ip16) {
        byte[] next = Arrays.copyOf(ip16, IP_BYTES);
        for (int i = IP_BYTES - 1; i >= 0; i--) {
            int v = (next[i] & 0xFF) + 1;
            next[i] = (byte) v;
            if (v <= 0xFF) {
                return next;
            }
        }
        return null;
    }

    @Nullable
    static byte[] decrement(byte[] ip16) {
        byte[] prev = Arrays.copyOf(ip16, IP_BYTES);
        for (int i = IP_BYTES - 1; i >= 0; i--) {
            int v = (prev[i] & 0xFF) - 1;
            prev[i] = (byte) v;
            if (v >= 0) {
                return prev;
            }
        }
        return null;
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

    boolean contains(byte[] addr, int offset) {
        int low = 0;
        int high = lo.length - 1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            if (Arrays.compareUnsigned(addr, offset, offset + IP_BYTES, lo[mid], 0, IP_BYTES) < 0) {
                high = mid - 1;
            } else if (Arrays.compareUnsigned(addr, offset, offset + IP_BYTES, hi[mid], 0, IP_BYTES) > 0) {
                low = mid + 1;
            } else {
                return true;
            }
        }
        return false;
    }

    int intervalCount() {
        return lo.length;
    }

    @Override
    public boolean canDrop(Statistics<Binary> statistics) {
        return lo.length == 0;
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
        if (lo.length == 0) {
            return "IpIntervalSetPredicate[empty]";
        }
        if (lo.length == 1) {
            HexFormat hex = HexFormat.of();
            if (Arrays.equals(lo[0], hi[0])) {
                return "IpIntervalSetPredicate[" + hex.formatHex(lo[0]) + "]";
            }
            return "IpIntervalSetPredicate[" + hex.formatHex(lo[0]) + ".." + hex.formatHex(hi[0]) + "]";
        }
        return "IpIntervalSetPredicate[intervals=" + lo.length + "]";
    }
}
