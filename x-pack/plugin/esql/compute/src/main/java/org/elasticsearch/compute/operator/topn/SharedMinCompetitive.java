/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;
import org.elasticsearch.compute.operator.SideChannel;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.compute.operator.topn.TopNOperator.BIG_NULL;
import static org.elasticsearch.compute.operator.topn.TopNOperator.SMALL_NULL;

/**
 * A thread safe, shared holder for the min competitive value from a
 * set of {@link TopNOperator}s.
 */
public class SharedMinCompetitive extends SideChannel {
    public record KeyConfig(ElementType elementType, TopNEncoder encoder, boolean asc, boolean nullsFirst) {}

    public static class Supplier extends SideChannel.Supplier<SharedMinCompetitive> {
        private final CircuitBreaker breaker;
        private final List<KeyConfig> keyConfigs;

        public Supplier(CircuitBreaker breaker, List<KeyConfig> keyConfig) {
            this.breaker = breaker;
            this.keyConfigs = keyConfig;
        }

        @Override
        protected SharedMinCompetitive build() {
            return new SharedMinCompetitive(breaker, keyConfigs, this);
        }

        public List<KeyConfig> keyConfigs() {
            return keyConfigs;
        }
    }

    private final Object lock = new Object();
    private final CircuitBreaker breaker;
    private final List<KeyConfig> keyConfig;

    /**
     * Immutable, ref-counted snapshot of the current full encoded competitive bound. The active
     * {@link #publishedBound} slot holds one reference; lock-free readers call {@link #tryRetain()}
     * before inspecting {@link #bytes} and {@link #release(CircuitBreaker)} in {@code finally}.
     * The breaker reservation is refunded only when the last reference drops to zero, so retired
     * snapshots stay charged for as long as any concurrent reader still holds them.
     */
    static final class BoundSnapshot {
        final byte[] bytes;
        private final AtomicInteger refs = new AtomicInteger(1);

        BoundSnapshot(byte[] bytes) {
            this.bytes = bytes;
        }

        boolean tryRetain() {
            while (true) {
                int current = refs.get();
                if (current == 0) {
                    return false;
                }
                if (refs.compareAndSet(current, current + 1)) {
                    return true;
                }
            }
        }

        void release(CircuitBreaker breaker) {
            if (refs.decrementAndGet() == 0 && bytes.length > 0) {
                breaker.addWithoutBreaking(-bytes.length);
            }
        }
    }

    /**
     * Immutable ref-counted snapshot of the current full encoded competitive bound, or {@code null}
     * if none has been published yet. Replaced with a fresh breaker-accounted snapshot on every
     * accepted {@link #offer}; never mutated in place, so observers can read it lock-free while
     * keeping the bytes charged until they release.
     */
    private volatile BoundSnapshot publishedBound;

    /**
     * Bumped under {@link #lock} on every accepted {@link #offer}, after {@link #publishedBound}
     * is assigned. Volatile so observers can confirm their view is current without locking.
     */
    private volatile long generation;
    private volatile DecodedBound cachedBound;
    private volatile DecodedLong cachedLongBound;

    /**
     * Set once the source can be abandoned entirely: under {@code NULLS FIRST} the top-K is full of
     * nulls, so no non-null row can ever be competitive. Mirrors
     * {@link SharedNumericThreshold#noFurtherCandidates()}.
     */
    private volatile boolean noFurtherCandidates;
    private boolean closed;
    @Nullable
    private volatile Long remoteLeadingLong;
    @Nullable
    private volatile BytesRef remoteLeadingBytes;

    private record DecodedBound(long generation, @Nullable BytesRef value) {}

    private record DecodedLong(long generation, @Nullable Long value) {}

    private record EncodedSnapshot(long generation, @Nullable byte[] copy) {}

    private SharedMinCompetitive(CircuitBreaker breaker, List<KeyConfig> keyConfig, Supplier supplier) {
        super(supplier);
        this.breaker = breaker;
        this.keyConfig = keyConfig;
    }

    public List<KeyConfig> configs() {
        return keyConfig;
    }

    /**
     * Offer an update to the min competitive value.
     * @param minCompetitive if it is accepted then the bytes are copied into an immutable array
     * @return whether the update was accepted. {@code false} here means the minimum
     *         value in the local top n is greater than or equal to the minimum
     *         competitive value already recorded
     */
    public boolean offer(BytesRef minCompetitive) {
        synchronized (lock) {
            BoundSnapshot current = publishedBound;
            if (current != null
                && current.bytes.length > 0
                && Arrays.compareUnsigned(
                    current.bytes,
                    0,
                    current.bytes.length,
                    minCompetitive.bytes,
                    minCompetitive.offset,
                    minCompetitive.offset + minCompetitive.length
                ) <= 0) {
                return false;
            }
            int newLen = minCompetitive.length;
            if (newLen > 0) {
                breaker.addEstimateBytesAndMaybeBreak(newLen, "min_competitive");
            }
            boolean installed = false;
            try {
                byte[] next = new byte[newLen];
                System.arraycopy(minCompetitive.bytes, minCompetitive.offset, next, 0, newLen);
                publishedBound = new BoundSnapshot(next);
                generation++;
                installed = true;
            } finally {
                if (installed == false && newLen > 0) {
                    breaker.addWithoutBreaking(-newLen);
                }
            }
            if (current != null) {
                current.release(breaker);
            }
            return true;
        }
    }

    /**
     * Signal that the source feeding this channel can stop entirely: no row it could still produce
     * can be competitive. The generic {@link TopNOperator} calls this for a single-key
     * {@code NULLS FIRST} sort once its top-K heap is saturated with nulls.
     */
    public void markNoFurtherCandidates() {
        noFurtherCandidates = true;
    }

    public boolean noFurtherCandidates() {
        return noFurtherCandidates;
    }

    /**
     * Generation of the current competitive bound. Incremented on every accepted {@link #offer}.
     */
    public long generation() {
        return generation;
    }

    @Nullable
    BoundSnapshot retainBound() {
        while (true) {
            BoundSnapshot snap = publishedBound;
            if (snap == null || snap.bytes.length == 0) {
                return null;
            }
            if (snap.tryRetain()) {
                return snap;
            }
        }
    }

    void releaseBound(BoundSnapshot snap) {
        snap.release(breaker);
    }

    /**
     * Counts trailing rows in {@code rows} (at index {@code >= minKeep}) whose full encoded sort
     * key is strictly worse than the current published competitive bound. Pins the immutable
     * {@link #publishedBound} snapshot lock-free so retired bytes remain breaker-charged while in
     * use, checks the last row as an O(1) fast path, and binary-searches the sorted suffix in
     * O(log K) otherwise. {@code rows} must be sorted best-first in unsigned bytewise key order
     * matching {@link #offer(BytesRef)}.
     *
     * @return number of strictly worse trailing rows, or {@code 0} if no bound has been published
     *         yet or all rows in {@code [minKeep, rows.size())} are competitive (including ties)
     */
    int countStrictlyWorseTrailing(List<TopNRow> rows, int minKeep) {
        BoundSnapshot snap = retainBound();
        if (snap == null) {
            return 0;
        }
        try {
            byte[] bound = snap.bytes;
            int hi = rows.size() - 1;
            if (hi < minKeep || compareKeys(rows.get(hi), bound) <= 0) {
                return 0;
            }
            int lo = minKeep;
            while (lo < hi) {
                int mid = (lo + hi) >>> 1;
                if (compareKeys(rows.get(mid), bound) > 0) {
                    hi = mid;
                } else {
                    lo = mid + 1;
                }
            }
            return rows.size() - lo;
        } finally {
            snap.release(breaker);
        }
    }

    private static int compareKeys(TopNRow row, byte[] bound) {
        BytesRef key = row.keys.bytesRefView();
        return Arrays.compareUnsigned(key.bytes, key.offset, key.offset + key.length, bound, 0, bound.length);
    }

    /**
     * Returns a deep copy of the raw encoded competitive bound, or {@code null} if no bound has
     * been published yet. Intended for tests that need to compare encoded bytes directly without
     * going through the decoder (which is not always defined for all encoders).
     */
    @Nullable
    BytesRef rawBound() {
        BoundSnapshot snap = retainBound();
        if (snap == null) {
            return null;
        }
        try {
            return BytesRef.deepCopyOf(new BytesRef(snap.bytes));
        } finally {
            snap.release(breaker);
        }
    }

    /**
     * Read the min competitive value. This will return {@code null} if there
     * isn't yet a min competitive value. Otherwise, this will return a
     * {@link Page} that contains single-position, single-valued {@link Block}s.
     */
    @Nullable
    public Page get(BlockFactory blockFactory) {
        BoundSnapshot snap = retainBound();
        if (snap == null) {
            // Not assigned anything yet
            return null;
        }
        try (BreakingBytesRefBuilder copy = new BreakingBytesRefBuilder(blockFactory.breaker(), "min_competitive_copy")) {
            copy.append(snap.bytes, 0, snap.bytes.length);
            ResultBuilder[] builders = new ResultBuilder[keyConfig.size()];
            BytesRef shallow = copy.bytesRefView();
            try {
                for (int i = 0; i < builders.length; i++) {
                    KeyConfig config = keyConfig.get(i);
                    ResultBuilder builder = ResultBuilder.resultBuilderFor(blockFactory, config.elementType, config.encoder, true, 1);
                    builders[i] = builder;
                    if (shallow.bytes[shallow.offset] == (config.nullsFirst ? SMALL_NULL : BIG_NULL)) {
                        builder.decodeValue(new BytesRef(new byte[] { 0 }));
                        shallow.offset += 1;
                        shallow.length -= 1;
                        continue;
                    }
                    shallow.offset += 1;
                    shallow.length -= 1;
                    builder.decodeKey(shallow, config.asc());
                    builder.decodeValue(new BytesRef(new byte[] { 1 }));
                }
                return new Page(ResultBuilder.buildAll(builders));
            } finally {
                Releasables.close(builders);
            }
        } finally {
            snap.release(breaker);
        }
    }

    /**
     * Decode the leading sort key's competitive bound into its raw {@link BytesRef} form, suitable
     * for comparing directly against a format reader's column min/max statistics. For multi-key
     * TopN sorts, only the leading key ({@code keyConfig.getFirst()}) is decoded.
     * <p>
     * Returns {@code null} when nothing has been offered yet, or when the most-competitive row's
     * leading key is itself {@code null} — in that case there is no usable byte bound, because every
     * non-null value may still be competitive (under NULLS LAST) and we must not skip any range.
     * <p>
     * The returned {@link BytesRef} is an independent, read-only view over an immutable byte array
     * that is never mutated in place. Callers may safely retain it after this method returns and
     * across subsequent {@link #offer} calls from other threads (a new offer publishes a fresh array
     * and leaves earlier ones untouched), but must not mutate it: concurrent readers may view the
     * same backing bytes.
     */
    @Nullable
    public BytesRef minCompetitiveValue() {
        assert keyConfig.isEmpty() == false : "minCompetitiveValue requires at least one sort key";
        BytesRef local = localLeadingBytes();
        BytesRef remote = remoteLeadingBytes;
        if (local == null) {
            return view(remote);
        }
        if (remote == null) {
            return view(local);
        }
        int cmp = local.compareTo(remote);
        boolean pickLocal = keyConfig.getFirst().asc() ? cmp <= 0 : cmp >= 0;
        return view(pickLocal ? local : remote);
    }

    /**
     * Returns an independent deep copy of this channel's <em>local</em> leading-key byte bound
     * (excluding any remote bound offered via {@link #offerRemoteLeadingBytes(BytesRef)}), or
     * {@code null} when no usable local bound exists, {@link #noFurtherCandidates()} is set, or
     * the leading key exceeds {@code maxBytes}.
     */
    @Nullable
    public BytesRef copyLocalLeadingBytes(int maxBytes) {
        if (noFurtherCandidates) {
            return null;
        }
        BytesRef local = localLeadingBytes();
        if (local == null || local.length > maxBytes) {
            return null;
        }
        return BytesRef.deepCopyOf(local);
    }

    @Nullable
    private BytesRef localLeadingBytes() {
        long gen = generation;
        if (gen == 0L) {
            return null;
        }
        DecodedBound cached = cachedBound;
        if (cached != null && cached.generation == gen) {
            return cached.value;
        }
        EncodedSnapshot snapshot = snapshotIfDifferent(cached == null ? -1L : cached.generation, Integer.MAX_VALUE);
        if (snapshot == null) {
            DecodedBound current = cachedBound;
            return current == null ? null : current.value;
        }
        BytesRef decoded = decodeBytesRef(keyConfig.getFirst(), snapshot.copy);
        // Publish the decoded bound for this generation. A benign race (two readers decoding the same
        // generation) just recomputes an identical value; the cached bytes are immutable once stored.
        cachedBound = new DecodedBound(snapshot.generation, decoded);
        return decoded;
    }

    /**
     * Returns the leading sort key's competitive bound in the raw {@code long} domain expected by
     * numeric format-reader thresholds ({@code LONG}, {@code INT}, {@code DOUBLE} via
     * {@link NumericUtils#doubleToSortableLong}, and {@code BOOLEAN} as {@code 1L}/{@code 0L}).
     * <p>
     * Returns {@code null} when nothing has been offered yet, when the leading key is {@code null}
     * or {@link Double#isNaN(double)}, or when the leading key's {@link ElementType} is not one of
     * those fixed-width numeric types. Lock-free on the reader hot path while the generation holds.
     */
    @Nullable
    public Long minCompetitiveLong() {
        assert keyConfig.isEmpty() == false : "minCompetitiveLong requires at least one sort key";
        Long local = localLeadingLong();
        Long remote = remoteLeadingLong;
        if (local == null) {
            return remote;
        }
        if (remote == null) {
            return local;
        }
        return keyConfig.getFirst().asc() ? Math.min(local, remote) : Math.max(local, remote);
    }

    /**
     * Returns this channel's <em>local</em> leading-key numeric bound (excluding any remote bound
     * offered via {@link #offerRemoteLeadingLong(long)}), or {@code null} when no usable local
     * bound exists or {@link #noFurtherCandidates()} is set.
     */
    @Nullable
    public Long copyLocalLeadingLong() {
        if (noFurtherCandidates) {
            return null;
        }
        return localLeadingLong();
    }

    @Nullable
    private Long localLeadingLong() {
        long gen = generation;
        if (gen == 0L) {
            return null;
        }
        DecodedLong cached = cachedLongBound;
        if (cached != null && cached.generation == gen) {
            return cached.value;
        }
        EncodedSnapshot snapshot = snapshotIfDifferent(cached == null ? -1L : cached.generation, 1 + Long.BYTES);
        if (snapshot == null) {
            DecodedLong current = cachedLongBound;
            return current == null ? null : current.value;
        }
        Long decoded = decodeLong(keyConfig.getFirst(), snapshot.copy);
        cachedLongBound = new DecodedLong(snapshot.generation, decoded);
        return decoded;
    }

    /**
     * Records a remote leading-key numeric bound without mutating {@link #publishedBound} (so
     * multi-key ties handled by {@link TopNOperator} are preserved). Ignored after close or when
     * the leading sort key is not a fixed-width numeric type.
     */
    public boolean offerRemoteLeadingLong(long value) {
        if (keyConfig.isEmpty()) {
            return false;
        }
        ElementType elementType = keyConfig.getFirst().elementType();
        if (isNumericBoundType(elementType) == false) {
            return false;
        }
        if (elementType == ElementType.DOUBLE && Double.isNaN(NumericUtils.sortableLongToDouble(value))) {
            return false;
        }
        boolean asc = keyConfig.getFirst().asc();
        synchronized (lock) {
            if (closed) {
                return false;
            }
            Long current = remoteLeadingLong;
            if (current != null && (asc ? value >= current : value <= current)) {
                return false;
            }
            remoteLeadingLong = value;
            return true;
        }
    }

    /**
     * Records a remote leading-key byte bound without mutating {@link #publishedBound} (so
     * multi-key ties handled by {@link TopNOperator} are preserved). Charges the breaker for the
     * copied bytes and refunds on replacement or {@link #closeSideChannel()}.
     */
    public boolean offerRemoteLeadingBytes(BytesRef value) {
        if (value == null || keyConfig.isEmpty() || keyConfig.getFirst().elementType() != ElementType.BYTES_REF) {
            return false;
        }
        boolean asc = keyConfig.getFirst().asc();
        synchronized (lock) {
            if (closed) {
                return false;
            }
            BytesRef current = remoteLeadingBytes;
            if (current != null) {
                int cmp = value.compareTo(current);
                if (asc ? cmp >= 0 : cmp <= 0) {
                    return false;
                }
            }
            int newLen = value.length;
            if (newLen > 0) {
                breaker.addEstimateBytesAndMaybeBreak(newLen, "min_competitive_remote");
            }
            boolean installed = false;
            try {
                byte[] copy = new byte[newLen];
                if (newLen > 0) {
                    System.arraycopy(value.bytes, value.offset, copy, 0, newLen);
                }
                remoteLeadingBytes = new BytesRef(copy);
                installed = true;
            } finally {
                if (installed == false && newLen > 0) {
                    breaker.addWithoutBreaking(-newLen);
                }
            }
            if (current != null && current.bytes.length > 0) {
                breaker.addWithoutBreaking(-current.bytes.length);
            }
            return true;
        }
    }

    // Returns null when cachedGeneration already matches the current generation, otherwise copies
    // up to maxBytes of the raw encoded bytes under the value monitor.
    @Nullable
    private EncodedSnapshot snapshotIfDifferent(long cachedGeneration, int maxBytes) {
        synchronized (lock) {
            if (cachedGeneration == generation) {
                return null;
            }
            BoundSnapshot current = publishedBound;
            int length = current == null ? 0 : Math.min(current.bytes.length, maxBytes);
            // Decoding munges the bytes in place (see TopNEncoder#decode*), so work on a private
            // copy and never touch the immutable array that other callers view read-only.
            byte[] copy = length == 0 ? null : Arrays.copyOfRange(current.bytes, 0, length);
            return new EncodedSnapshot(generation, copy);
        }
    }

    private static boolean isNumericBoundType(ElementType elementType) {
        return elementType == ElementType.LONG
            || elementType == ElementType.INT
            || elementType == ElementType.DOUBLE
            || elementType == ElementType.BOOLEAN;
    }

    @Nullable
    private static BytesRef nonNullLeadingKey(KeyConfig config, @Nullable byte[] copy) {
        if (copy == null || copy.length == 0) {
            return null;
        }
        BytesRef encoded = new BytesRef(copy, 0, copy.length);
        // The first byte is the per-key marker written by the KeyExtractor: the "null" sentinel for
        // the configured nulls position, otherwise the "non-null" marker. A null most-competitive
        // leading key yields no usable bound.
        byte nullMarker = config.nullsFirst() ? SMALL_NULL : BIG_NULL;
        if (encoded.bytes[encoded.offset] == nullMarker) {
            return null;
        }
        encoded.offset += 1;
        encoded.length -= 1;
        return encoded;
    }

    @Nullable
    private static BytesRef decodeBytesRef(KeyConfig config, @Nullable byte[] copy) {
        BytesRef encoded = nonNullLeadingKey(config, copy);
        if (encoded == null) {
            return null;
        }
        BytesRef decoded = config.encoder().toSortable(config.asc()).decodeBytesRef(encoded, new BytesRef());
        // Compact to exact bytes so the cached array can be shared read-only across reader threads.
        return BytesRef.deepCopyOf(decoded);
    }

    @Nullable
    private static Long decodeLong(KeyConfig config, @Nullable byte[] copy) {
        ElementType elementType = config.elementType();
        if (isNumericBoundType(elementType) == false) {
            return null;
        }
        BytesRef encoded = nonNullLeadingKey(config, copy);
        if (encoded == null) {
            return null;
        }
        TopNEncoder sortable = config.encoder().toSortable(config.asc());
        return switch (elementType) {
            case LONG -> sortable.decodeLong(encoded);
            case INT -> (long) sortable.decodeInt(encoded);
            case DOUBLE -> {
                double d = sortable.decodeDouble(encoded);
                yield Double.isNaN(d) ? null : NumericUtils.doubleToSortableLong(d);
            }
            case BOOLEAN -> sortable.decodeBoolean(encoded) ? 1L : 0L;
            default -> null;
        };
    }

    @Nullable
    private static BytesRef view(@Nullable BytesRef cached) {
        return cached == null ? null : new BytesRef(cached.bytes, cached.offset, cached.length);
    }

    @Override
    protected void closeSideChannel() {
        synchronized (lock) {
            closed = true;
            BoundSnapshot current = publishedBound;
            publishedBound = null;
            remoteLeadingLong = null;
            BytesRef remote = remoteLeadingBytes;
            remoteLeadingBytes = null;
            if (current != null) {
                current.release(breaker);
            }
            if (remote != null && remote.bytes.length > 0) {
                breaker.addWithoutBreaking(-remote.bytes.length);
            }
        }
    }
}
