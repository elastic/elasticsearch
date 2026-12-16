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

import java.util.Arrays;
import java.util.HexFormat;

/**
 * {@link UserDefinedPredicate} over string-backed Parquet {@code BINARY} columns declared as ES|QL
 * {@code ip}, matching dictionary entries against either a sorted set of 16-byte IPv6/IPv4-mapped
 * point values or a single inclusive/exclusive bound via {@link StringUtils#parseIP(String)}.
 */
final class IpIntervalSetPredicate extends UserDefinedPredicate<Binary> implements java.io.Serializable {

    private static final int IP_BYTES = 16;

    @Nullable
    private final byte[][] points;
    @Nullable
    private final byte[] bound;
    private final boolean isLower;
    private final boolean inclusive;

    private IpIntervalSetPredicate(@Nullable byte[][] points, @Nullable byte[] bound, boolean isLower, boolean inclusive) {
        this.points = points;
        this.bound = bound;
        this.isLower = isLower;
        this.inclusive = inclusive;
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
        return new IpIntervalSetPredicate(copy, null, false, false);
    }

    /** Creates a single-bound predicate comparing normalized 16-byte addresses against {@code ip16}. */
    static IpIntervalSetPredicate bound(byte[] ip16, boolean isLower, boolean inclusive) {
        return new IpIntervalSetPredicate(null, requireIp16(ip16), isLower, inclusive);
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
        int cmp = Arrays.compareUnsigned(addr, offset, offset + IP_BYTES, bound, 0, IP_BYTES);
        return isLower ? (inclusive ? cmp >= 0 : cmp > 0) : (inclusive ? cmp <= 0 : cmp < 0);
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
        return "IpIntervalSetPredicate["
            + (points != null
                ? "points=" + points.length
                : (isLower ? (inclusive ? ">=" : ">") : (inclusive ? "<=" : "<")) + HexFormat.of().formatHex(bound))
            + "]";
    }
}
