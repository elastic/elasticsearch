/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitive;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

/**
 * Per-query descriptor for the live TopN threshold exposed to format readers.
 * <p>
 * A descriptor is backed by exactly one side-channel, selected by {@link #elementType()}:
 * <ul>
 *     <li>fixed-width numeric sort keys (LONG, INT, DOUBLE, BOOLEAN) publish a raw {@code long}
 *         bound through a {@link SharedNumericThreshold} fed by the {@code NumericTopNOperator},
 *         or a leading-key encoded bound through {@link SharedMinCompetitive} fed by the generic
 *         {@code TopNOperator};</li>
 *     <li>{@code BYTES_REF} sort keys (keyword/text) publish an encoded competitive bound through a
 *         {@link SharedMinCompetitive} fed by the generic {@code TopNOperator}. The encoded bound is
 *         decoded back to a raw {@link BytesRef} on demand so readers can compare it directly against
 *         a column's min/max string statistics.</li>
 * </ul>
 * Readers branch on {@link #elementType()} and call the matching {@code dominates} overload.
 */
public final class DynamicThreshold implements Releasable {
    private final String columnName;
    private final ElementType elementType;
    private final boolean ascending;
    private final boolean nullsFirst;
    @Nullable
    private final LongBound longBound;
    @Nullable
    private final SharedMinCompetitive bytesChannel;

    private interface LongBound extends Releasable {
        boolean dominates(long rangeMin, long rangeMax);

        boolean noFurtherCandidates();

        boolean hasBound();
    }

    private static final class NumericThresholdBound implements LongBound {
        private final SharedNumericThreshold channel;
        private final boolean ascending;

        private NumericThresholdBound(SharedNumericThreshold channel, boolean ascending) {
            this.channel = channel;
            this.ascending = ascending;
        }

        @Override
        public boolean dominates(long rangeMin, long rangeMax) {
            return channel.dominates(rangeMin, rangeMax);
        }

        @Override
        public boolean noFurtherCandidates() {
            return channel.noFurtherCandidates();
        }

        @Override
        public boolean hasBound() {
            return ascending ? channel.current() != Long.MAX_VALUE : channel.current() != Long.MIN_VALUE;
        }

        @Override
        public void close() {
            channel.close();
        }
    }

    private static final class MinCompetitiveLongBound implements LongBound {
        private final SharedMinCompetitive channel;
        private final boolean ascending;

        private MinCompetitiveLongBound(SharedMinCompetitive channel, boolean ascending) {
            this.channel = channel;
            this.ascending = ascending;
        }

        @Override
        public boolean dominates(long rangeMin, long rangeMax) {
            Long bound = channel.minCompetitiveLong();
            if (bound == null) {
                return false;
            }
            return ascending ? rangeMin > bound : rangeMax < bound;
        }

        @Override
        public boolean noFurtherCandidates() {
            return channel.noFurtherCandidates();
        }

        @Override
        public boolean hasBound() {
            return channel.minCompetitiveLong() != null;
        }

        @Override
        public void close() {
            channel.close();
        }
    }

    public DynamicThreshold(
        String columnName,
        ElementType elementType,
        boolean ascending,
        boolean nullsFirst,
        SharedNumericThreshold channel
    ) {
        if (elementType == null) {
            throw new IllegalArgumentException("elementType must not be null");
        }
        if (channel == null) {
            throw new IllegalArgumentException("channel must not be null");
        }
        if (elementType == ElementType.BYTES_REF) {
            throw new IllegalArgumentException("BYTES_REF thresholds cannot use SharedNumericThreshold");
        }
        this.columnName = columnName;
        this.elementType = elementType;
        this.ascending = ascending;
        this.nullsFirst = nullsFirst;
        this.longBound = new NumericThresholdBound(channel, ascending);
        this.bytesChannel = null;
    }

    /**
     * Build a {@code BYTES_REF} threshold backed by the generic {@code TopNOperator}'s
     * {@link SharedMinCompetitive} side-channel.
     */
    public DynamicThreshold(String columnName, boolean ascending, boolean nullsFirst, SharedMinCompetitive channel) {
        this(columnName, ElementType.BYTES_REF, ascending, nullsFirst, channel);
    }

    /**
     * Build a threshold (either {@code BYTES_REF} or fixed-width numeric) backed by the generic
     * {@code TopNOperator}'s {@link SharedMinCompetitive} side-channel.
     */
    public DynamicThreshold(
        String columnName,
        ElementType elementType,
        boolean ascending,
        boolean nullsFirst,
        SharedMinCompetitive channel
    ) {
        if (elementType == null) {
            throw new IllegalArgumentException("elementType must not be null");
        }
        if (channel == null) {
            throw new IllegalArgumentException("channel must not be null");
        }
        if (elementType != ElementType.BYTES_REF && isNumericThresholdType(elementType) == false) {
            throw new IllegalArgumentException("unsupported elementType for SharedMinCompetitive threshold: [" + elementType + "]");
        }
        this.columnName = columnName;
        this.elementType = elementType;
        this.ascending = ascending;
        this.nullsFirst = nullsFirst;
        if (elementType == ElementType.BYTES_REF) {
            this.longBound = null;
            this.bytesChannel = channel;
        } else {
            this.longBound = new MinCompetitiveLongBound(channel, ascending);
            this.bytesChannel = null;
        }
    }

    private static boolean isNumericThresholdType(ElementType elementType) {
        return elementType == ElementType.LONG
            || elementType == ElementType.INT
            || elementType == ElementType.DOUBLE
            || elementType == ElementType.BOOLEAN;
    }

    public String columnName() {
        return columnName;
    }

    public ElementType elementType() {
        return elementType;
    }

    public boolean nullsFirst() {
        return nullsFirst;
    }

    public boolean dominates(long rangeMin, long rangeMax) {
        requireNumeric();
        if (longBound.noFurtherCandidates()) {
            return true;
        }
        return longBound.dominates(rangeMin, rangeMax);
    }

    public boolean dominates(long rangeMin, long rangeMax, long nullCount) {
        requireNumeric();
        if (longBound.noFurtherCandidates()) {
            return true;
        }
        if (nullCount > 0 && nullsFirst) {
            return false;
        }
        return longBound.dominates(rangeMin, rangeMax);
    }

    /**
     * Whether the {@code [rangeMin, rangeMax]} string statistics of a row group/stripe are strictly
     * dominated by the current {@code BYTES_REF} competitive bound. Mirrors
     * {@link #dominates(long, long)}: equality is deliberately not skipped because row-position
     * tiebreakers can still matter. Returns {@code false} when no usable bound has been published
     * yet (or the bound is a null key).
     */
    public boolean dominates(BytesRef rangeMin, BytesRef rangeMax) {
        requireBytes();
        if (bytesChannel.noFurtherCandidates()) {
            return true;
        }
        BytesRef bound = bytesChannel.minCompetitiveValue();
        if (bound == null) {
            return false;
        }
        return ascending ? rangeMin.compareTo(bound) > 0 : rangeMax.compareTo(bound) < 0;
    }

    public boolean dominates(BytesRef rangeMin, BytesRef rangeMax, long nullCount) {
        requireBytes();
        if (bytesChannel.noFurtherCandidates()) {
            return true;
        }
        if (nullCount > 0 && nullsFirst) {
            return false;
        }
        // Inlined rather than delegating to dominates(rangeMin, rangeMax) to avoid re-running the
        // guard and side-channel reads on the per-row-group hot path, mirroring the numeric 3-arg.
        BytesRef bound = bytesChannel.minCompetitiveValue();
        if (bound == null) {
            return false;
        }
        return ascending ? rangeMin.compareTo(bound) > 0 : rangeMax.compareTo(bound) < 0;
    }

    /**
     * Soundness-preserving variant of {@link #dominates(BytesRef, BytesRef, long)} for raw byte
     * bounds from a column whose reader runs {@code Utf8Sanitizer} (replacing each maximal
     * ill-formed UTF-8 subsequence with {@code U+FFFD} = {@code EF BF BD}).
     * <p>
     * Checking only the page's {@code min}/{@code max} bytes is not enough because repair can move
     * a malformed interior value outside the raw interval. Requiring every byte of {@code bound}
     * in {@code [0, min(d + 1, bound.length))} (where {@code d} is the first differing byte index
     * against the checked page bound, or the shorter length on a prefix) to be pure ASCII
     * ({@code (b & 0x80) == 0}) guarantees no valid or malformed byte sequence in
     * {@code [rangeMin, rangeMax]} can cross {@code bound} after sanitization:
     * <ul>
     *   <li>ASC ({@code bound < rangeMin <= v}): any differing byte {@code k <= d} satisfies
     *       {@code v[k] > bound[k]} with pure-ASCII {@code bound[0..k]}, so repair either keeps
     *       {@code v[k]} unchanged or lifts {@code >= 0x80} to {@code >= 0xC2 > bound[k]}; if
     *       {@code bound} is a pure-ASCII strict prefix of {@code v}, repair keeps {@code bound}
     *       followed by at least one byte.</li>
     *   <li>DESC ({@code v <= rangeMax < bound}): either {@code v} is a pure-ASCII strict prefix
     *       of {@code bound}, or {@code v} differs at some {@code k <= d} with
     *       {@code v[k] < bound[k] < 0x80}, so {@code v[0..k]} is pure ASCII and unchanged by
     *       repair.</li>
     * </ul>
     */
    public boolean dominatesUtf8Sanitized(BytesRef rangeMin, BytesRef rangeMax, long nullCount) {
        requireBytes();
        if (bytesChannel.noFurtherCandidates()) {
            return true;
        }
        if (nullCount > 0 && nullsFirst) {
            return false;
        }
        BytesRef bound = bytesChannel.minCompetitiveValue();
        if (bound == null) {
            return false;
        }
        if (ascending) {
            return rangeMin.compareTo(bound) > 0 && isAsciiDiscriminatingPrefix(rangeMin, bound);
        }
        return rangeMax.compareTo(bound) < 0 && isAsciiDiscriminatingPrefix(rangeMax, bound);
    }

    static boolean isAsciiDiscriminatingPrefix(BytesRef pageBound, BytesRef threshold) {
        int minLen = Math.min(pageBound.length, threshold.length);
        int d = 0;
        while (d < minLen && pageBound.bytes[pageBound.offset + d] == threshold.bytes[threshold.offset + d]) {
            d++;
        }
        int checkEnd = Math.min(d + 1, threshold.length);
        for (int i = 0; i < checkEnd; i++) {
            if ((threshold.bytes[threshold.offset + i] & 0x80) != 0) {
                return false;
            }
        }
        return true;
    }

    public boolean dominatesNulls(long nullCount) {
        if (noFurtherCandidates()) {
            return true;
        }
        return nullCount > 0 && nullsFirst == false && hasBound();
    }

    public boolean noFurtherCandidates() {
        return longBound != null ? longBound.noFurtherCandidates() : bytesChannel.noFurtherCandidates();
    }

    private void requireNumeric() {
        if (longBound == null) {
            throw new IllegalStateException("numeric threshold operation invoked on a [" + elementType + "] DynamicThreshold");
        }
    }

    private void requireBytes() {
        if (bytesChannel == null) {
            throw new IllegalStateException("BytesRef threshold operation invoked on a [" + elementType + "] DynamicThreshold");
        }
    }

    public boolean hasBound() {
        return longBound != null ? longBound.hasBound() : bytesChannel.minCompetitiveValue() != null;
    }

    @Override
    public void close() {
        Releasables.close(longBound, bytesChannel);
    }
}
