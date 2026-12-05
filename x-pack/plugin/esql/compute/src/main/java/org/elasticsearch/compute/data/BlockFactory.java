/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.memory.rounding.RoundingPolicy;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.PagedBytesCursor;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.compute.data.Block.MvOrdering;
import org.elasticsearch.compute.data.arrow.CircuitBreakerAllocationListener;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.exponentialhistogram.ExponentialHistogram;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.monitor.jvm.JvmInfo;

import java.lang.ref.Cleaner;
import java.util.BitSet;

public class BlockFactory {

    public static final String LOCAL_BREAKER_OVER_RESERVED_SIZE_SETTING = "esql.block_factory.local_breaker.over_reserved";
    /**
     * Local breakers should reserve as much as they can to minimize calls to the global breaker.
     * Live drivers are bounded by roughly 1.5 * CPUs, and CPUs scale with heap, so the reserve is sized by heap:
     * - under 4GB: 8KB / 512KB
     * - 4GB to 8GB: 128KB / 2MB
     * - over 8GB: 512KB / 4MB
     */
    public static final ByteSizeValue LOCAL_BREAKER_OVER_RESERVED_DEFAULT_SIZE = defaultLocalBreakerOverReserved(
        JvmInfo.jvmInfo().getMem().getHeapMax()
    );

    public static final String LOCAL_BREAKER_OVER_RESERVED_MAX_SIZE_SETTING = "esql.block_factory.local_breaker.max_over_reserved";
    public static final ByteSizeValue LOCAL_BREAKER_OVER_RESERVED_DEFAULT_MAX_SIZE = defaultLocalBreakerMaxOverReserved(
        JvmInfo.jvmInfo().getMem().getHeapMax()
    );

    public static final String MAX_BLOCK_PRIMITIVE_ARRAY_SIZE_SETTING = "esql.block_factory.max_block_primitive_array_size";
    public static final ByteSizeValue DEFAULT_MAX_BLOCK_PRIMITIVE_ARRAY_SIZE = ByteSizeValue.ofKb(512);

    // The same as PlannerSettings.BYTES_REF_RAM_OVERESTIMATE_THRESHOLD
    public static final ByteSizeValue DEFAULT_BYTES_REF_RAM_OVERESTIMATE_THRESHOLD = ByteSizeValue.ofMb(1);
    // The same as PlannerSettings.BYTES_REF_RAM_OVERESTIMATE_FACTOR
    public static final double DEFAULT_BYTES_REF_RAM_OVERESTIMATE_FACTOR = 2.5;

    /**
     * Exact-fit rounding policy for the Arrow root allocator. We use {@code arrow-memory-unsafe},
     * whose {@code UnsafeAllocationManager} is a straight malloc/free with no free list or size
     * classes. The default power-of-two rounding exists to feed a pooled allocator
     * ({@code arrow-memory-netty}); without that pool, it only wastes memory (up to 2x for
     * sub-16 MiB allocations). Pass this policy to let the OS allocator handle alignment.
     */
    private static final RoundingPolicy EXACT_FIT_ROUNDING_POLICY = requestSize -> requestSize;

    private static final Logger log = LogManager.getLogger(BlockFactory.class);

    private final CircuitBreaker breaker;

    private final BigArrays bigArrays;
    private final long maxPrimitiveArrayBytes;
    private final BlockFactory parent;
    /**
     * The factory whose Arrow allocator this root factory uses. Set on the factories of {@link #newQueryFactory}.
     */
    private final BlockFactory arrowAllocatorOwner;
    private final long bytesRefRamOverestimateThreshold;
    private final double bytesRefRamOverestimateFactor;
    private final LocalArrayPool localPool;
    protected volatile BufferAllocator arrowAllocator;
    private static final Cleaner cleaner = Cleaner.create();

    /**
     * {@return a builder for constructing a {@link BlockFactory}}
     */
    public static BlockFactoryBuilder builder(BigArrays bigArrays) {
        return new BlockFactoryBuilder(bigArrays);
    }

    protected BlockFactory(BlockFactoryBuilder builder, BlockFactory parent) {
        this(builder, parent, null);
    }

    protected BlockFactory(BlockFactoryBuilder builder, BlockFactory parent, BlockFactory arrowAllocatorOwner) {
        this.arrowAllocatorOwner = arrowAllocatorOwner;
        this.bigArrays = builder.bigArrays;
        this.breaker = builder.breaker == null ? bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST) : builder.breaker;
        this.maxPrimitiveArrayBytes = builder.maxPrimitiveArraySize;
        this.bytesRefRamOverestimateThreshold = builder.bytesRefRamOverestimateThreshold;
        this.bytesRefRamOverestimateFactor = builder.bytesRefRamOverestimateFactor;
        this.parent = parent;
        assert breaker instanceof LocalCircuitBreaker == false
            || (parent != null && ((LocalCircuitBreaker) builder.breaker).parentBreaker() == parent.breaker)
            : "use local breaker without parent block factory";
        this.localPool = breaker instanceof LocalCircuitBreaker localBreaker ? localBreaker.pool() : null;
    }

    public BlockFactory(CircuitBreaker breaker, BigArrays bigArrays) {
        this(BlockFactory.builder(bigArrays).breaker(breaker), null);
    }

    // For testing
    public CircuitBreaker breaker() {
        return breaker;
    }

    /**
     * Returns the Arrow {@link BufferAllocator} bound to this factory. One root allocator per
     * top-level factory; child factories share it. There is no per-query close hook
     * ({@code BlockFactory} is not {@link org.elasticsearch.core.Releasable}).
     *
     * @deprecated Do not allocate storage-read buffers here. Those paths use heap {@code byte[]}
     *             charged to {@link #breaker()}. This allocator remains for wrapping Arrow vectors
     *             (compute ArrowBuf blocks, Flight).
     */
    @Deprecated
    public BufferAllocator arrowAllocator() {
        // There's one root Arrow allocator per top-level block factory.
        // Ideally, we should have one child allocator per ESQL query to check buffer leaks at the end of each query, but there's no
        // obvious lifecycle hook for that: BlockFactories are not Releasable, and child blockfactories are created only to use a
        // LocalBreaker that reduces the number of atomic counting operations.
        if (arrowAllocator == null) {
            synchronized (this) {
                if (arrowAllocator == null) {
                    if (this.parent == null && arrowAllocatorOwner == null) {
                        // Root block factory
                        var listener = new CircuitBreakerAllocationListener(breaker);
                        var allocator = new RootAllocator(listener, Long.MAX_VALUE, EXACT_FIT_ROUNDING_POLICY);
                        cleaner.register(this, () -> {
                            try {
                                allocator.close();
                            } catch (Exception e) {
                                log.error("Error closing the Arrow root allocator", e);
                            }
                        });
                        arrowAllocator = allocator;
                    } else {
                        arrowAllocator = childFactoryAllocator();
                    }
                }
            }
        }
        return arrowAllocator;
    }

    protected BufferAllocator childFactoryAllocator() {
        // Store it locally to avoid crawling the parent chain every time we need it.
        // Overridden in tests
        return parent != null ? parent.arrowAllocator() : arrowAllocatorOwner.arrowAllocator();
    }

    // For testing
    public BigArrays bigArrays() {
        return bigArrays;
    }

    /**
     * Returns the root (request-level) {@link BlockFactory} for this factory chain, or {@code this}
     * if this is already a root factory.
     * <p>
     * The root factory's circuit breaker is the global request breaker (thread-safe atomic counters);
     * child factories wrap a {@link LocalCircuitBreaker} bound to a single driver thread for hot-path
     * allocations. Code that allocates blocks from outside the driver run loop (e.g. on a producer
     * thread that hands pages to the driver via a buffer) must use the root factory so accounting is
     * not racy against the driver thread. See {@link Block#allowPassingToDifferentDriver()} for the
     * complementary release-side mechanism.
     */
    public BlockFactory parent() {
        return parent != null ? parent : this;
    }

    public long bytesRefRamOverestimateThreshold() {
        return bytesRefRamOverestimateThreshold;
    }

    public double bytesRefRamOverestimateFactor() {
        return bytesRefRamOverestimateFactor;
    }

    /**
     * A root factory for the blocks of one query. It allocates through {@code breaker} and {@code bigArrays}. Arrow
     * buffers still come from this factory's allocator.
     */
    public BlockFactory newQueryFactory(CircuitBreaker breaker, BigArrays bigArrays) {
        return new BlockFactory(
            BlockFactory.builder(bigArrays)
                .breaker(breaker)
                .maxPrimitiveArraySize(maxPrimitiveArrayBytes)
                .bytesRefRamOverestimateThreshold(bytesRefRamOverestimateThreshold)
                .bytesRefRamOverestimateFactor(bytesRefRamOverestimateFactor),
            null,
            this
        );
    }

    public BlockFactory newChildFactory(LocalCircuitBreaker childBreaker) {
        if (childBreaker.parentBreaker() != breaker) {
            throw new IllegalStateException("Different parent breaker");
        }
        return new BlockFactory(
            BlockFactory.builder(bigArrays)
                .breaker(childBreaker)
                .maxPrimitiveArraySize(maxPrimitiveArrayBytes)
                .bytesRefRamOverestimateThreshold(bytesRefRamOverestimateThreshold)
                .bytesRefRamOverestimateFactor(bytesRefRamOverestimateFactor),
            this
        );
    }

    /**
     * A factory for blocks built off a driver's run loop, e.g. by the I/O and parser threads of one external-source
     * operator, that charges through {@code producerBreaker}'s reserve instead of hitting this factory's shared
     * breaker on every block.
     * <p>
     * The new factory is a root of its own: its breaker is thread-safe, so {@link Block#allowPassingToDifferentDriver()}
     * keeps blocks on it and their releases refill the reserve too. Its {@link BigArrays}, which back e.g. the
     * {@link BytesRefArray} of a bytes ref vector, charge the same reserve. Arrow buffers still come from this factory's
     * allocator. The caller owns {@code producerBreaker} and may close it while producers still run: blocks allocated
     * or released after that pass straight through to this factory's breaker.
     */
    public BlockFactory newProducerFactory(ConcurrentReservingCircuitBreaker producerBreaker) {
        if (producerBreaker.parentBreaker() != breaker) {
            throw new IllegalStateException("Different parent breaker");
        }
        return new BlockFactory(
            BlockFactory.builder(producerBreaker.bigArrays(bigArrays))
                .breaker(producerBreaker)
                .maxPrimitiveArraySize(maxPrimitiveArrayBytes)
                .bytesRefRamOverestimateThreshold(bytesRefRamOverestimateThreshold)
                .bytesRefRamOverestimateFactor(bytesRefRamOverestimateFactor),
            null,
            this
        );
    }

    /**
     * Adjust the circuit breaker with the given delta, if the delta is negative, the breaker will
     * be adjusted without tripping.
     * @throws CircuitBreakingException if the breaker was put above its limit
     */
    public void adjustBreaker(final long delta) throws CircuitBreakingException {
        // checking breaker means potentially tripping, but it doesn't
        // have to if the delta is negative
        if (delta > 0) {
            breaker.addEstimateBytesAndMaybeBreak(delta, "<esql_block_factory>");
        } else {
            breaker.addWithoutBreaking(delta);
        }
    }

    /** Pre-adjusts the breaker for the given position count and element type. Returns the pre-adjusted amount. */
    public long preAdjustBreakerForBoolean(int positionCount) {
        long bytes = (long) positionCount * Byte.BYTES;
        adjustBreaker(bytes);
        return bytes;
    }

    public long preAdjustBreakerForByte(int positionCount) {
        long bytes = (long) positionCount * Byte.BYTES;
        adjustBreaker(bytes);
        return bytes;
    }

    public long preAdjustBreakerForShort(int positionCount) {
        long bytes = (long) positionCount * Short.BYTES;
        adjustBreaker(bytes);
        return bytes;
    }

    public long preAdjustBreakerForInt(int positionCount) {
        long bytes = (long) positionCount * Integer.BYTES;
        adjustBreaker(bytes);
        return bytes;
    }

    public long preAdjustBreakerForLong(int positionCount) {
        long bytes = (long) positionCount * Long.BYTES;
        adjustBreaker(bytes);
        return bytes;
    }

    public long preAdjustBreakerForDouble(int positionCount) {
        long bytes = (long) positionCount * Double.BYTES;
        adjustBreaker(bytes);
        return bytes;
    }

    public BooleanBlock.Builder newBooleanBlockBuilder(int estimatedSize) {
        return new BooleanBlockBuilder(estimatedSize, this);
    }

    /**
     * Build a {@link BooleanVector.FixedBuilder} that never grows.
     */
    public BooleanVector.FixedBuilder newBooleanVectorFixedBuilder(int size) {
        return new BooleanVectorFixedBuilder(size, this);
    }

    public final BooleanBlock newBooleanArrayBlock(boolean[] values, int pc, int[] firstValueIndexes, BitSet nulls, MvOrdering mvOrdering) {
        return newBooleanArrayBlock(values, pc, firstValueIndexes, nulls, mvOrdering, 0L);
    }

    public BooleanBlock newBooleanArrayBlock(boolean[] values, int pc, int[] fvi, BitSet nulls, MvOrdering mvOrder, long preAdjustedBytes) {
        var b = new BooleanArrayBlock(values, pc, fvi, nulls, mvOrder, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    public BooleanVector.Builder newBooleanVectorBuilder(int estimatedSize) {
        return new BooleanVectorBuilder(estimatedSize, this);
    }

    public final BooleanVector newBooleanArrayVector(boolean[] values, int positionCount) {
        return newBooleanArrayVector(values, positionCount, 0L);
    }

    public BooleanVector newBooleanArrayVector(boolean[] values, int positionCount, long preAdjustedBytes) {
        var b = new BooleanArrayVector(values, positionCount, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    public final BooleanBlock newConstantBooleanBlockWith(boolean value, int positions) {
        return newConstantBooleanBlockWith(value, positions, 0L);
    }

    public BooleanBlock newConstantBooleanBlockWith(boolean value, int positions, long preAdjustedBytes) {
        return newConstantBooleanVector(value, positions, preAdjustedBytes).asBlock();
    }

    public final BooleanVector newConstantBooleanVector(boolean value, int positions) {
        return newConstantBooleanVector(value, positions, 0L);
    }

    public BooleanVector newConstantBooleanVector(boolean value, int positions, long preAdjustedBytes) {
        adjustBreaker(ConstantBooleanVector.RAM_BYTES_USED - preAdjustedBytes);
        var v = new ConstantBooleanVector(value, positions, this);
        assert v.ramBytesUsed() == ConstantBooleanVector.RAM_BYTES_USED;
        return v;
    }

    public final IntBlock.Builder newIntBlockBuilder(int estimatedSize) {
        return newIntBlockBuilder(estimatedSize, false);
    }

    /**
     * @param enablePooling Use this for short-lived blocks to let the driver reuse the backing arrays
     */
    public IntBlock.Builder newIntBlockBuilder(int estimatedSize, boolean enablePooling) {
        return new IntBlockBuilder(estimatedSize, this, enablePooling && localPool != null);
    }

    public final IntBlock newIntArrayBlock(int[] values, int positionCount, int[] firstValueIndexes, BitSet nulls, MvOrdering mvOrdering) {
        return newIntArrayBlock(values, positionCount, firstValueIndexes, nulls, mvOrdering, 0L);
    }

    public IntBlock newIntArrayBlock(int[] values, int pc, int[] fvi, BitSet nulls, MvOrdering mvOrdering, long preAdjustedBytes) {
        var b = new IntArrayBlock(values, pc, fvi, nulls, mvOrdering, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    public IntVector.Builder newIntVectorBuilder(int estimatedSize) {
        return new IntVectorBuilder(estimatedSize, this);
    }

    /**
     * Build a {@link IntVector.FixedBuilder} that never grows.
     */
    public final IntVector.FixedBuilder newIntVectorFixedBuilder(int size) {
        return newIntVectorFixedBuilder(size, false);
    }

    /**
     * @param enablePooling Use this for short-lived vectors to let the driver reuse the backing array
     */
    public IntVector.FixedBuilder newIntVectorFixedBuilder(int size, boolean enablePooling) {
        return new IntVectorFixedBuilder(size, this, enablePooling && localPool != null);
    }

    /**
     * Creates a new Vector with the given values and positionCount. Equivalent to:
     *   newIntArrayVector(values, positionCount, 0L); // with zero pre-adjusted bytes
     */
    public final IntVector newIntArrayVector(int[] values, int positionCount) {
        return newIntArrayVector(values, positionCount, 0L);
    }

    /**
     * Creates a new Vector with the given values and positionCount, where the caller has already
     * pre-adjusted a number of bytes with the factory's breaker.
     *
     * long preAdjustedBytes = blockFactory.preAdjustBreakerForInt(positionCount);
     * int[] values = new int[positionCount];
     * for (int i = 0; i &lt; positionCount; i++) {
     *   values[i] = doWhateverStuff
     * }
     * var vector = blockFactory.newIntArrayVector(values, positionCount, preAdjustedBytes);
     */
    public IntVector newIntArrayVector(int[] values, int positionCount, long preAdjustedBytes) {
        var b = new IntArrayVector(values, positionCount, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    /**
     * Creates a new {@link IntVector} backed by a {@code byte[]}. Nothing is checked here: the caller must only use this
     * when the source range fits in a signed byte, as for example when the decoder knows the minimum and maximum of the
     * values, and must have narrowed the values without loss.
     */
    public final IntVector newIntArrayVector(byte[] values, int positionCount) {
        return newIntArrayVector(values, positionCount, 0L);
    }

    /**
     * Like {@link #newIntArrayVector(byte[], int)}, where the caller has already pre-adjusted a number of bytes with the
     * factory's breaker.
     */
    public IntVector newIntArrayVector(byte[] values, int positionCount, long preAdjustedBytes) {
        var b = new IntByteArrayVector(values, positionCount, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    /**
     * Creates a new {@link IntVector} backed by a {@code short[]}. Nothing is checked here: the caller must only use this
     * when the source range fits in a signed short and must have narrowed the values without loss.
     */
    public final IntVector newIntArrayVector(short[] values, int positionCount) {
        return newIntArrayVector(values, positionCount, 0L);
    }

    /**
     * Like {@link #newIntArrayVector(short[], int)}, where the caller has already pre-adjusted a number of bytes with the
     * factory's breaker.
     */
    public IntVector newIntArrayVector(short[] values, int positionCount, long preAdjustedBytes) {
        var b = new IntShortArrayVector(values, positionCount, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    public final IntBlock newConstantIntBlockWith(int value, int positions) {
        return newConstantIntBlockWith(value, positions, 0L);
    }

    public IntBlock newConstantIntBlockWith(int value, int positions, long preAdjustedBytes) {
        return newConstantIntVector(value, positions, preAdjustedBytes).asBlock();
    }

    public final IntVector newConstantIntVector(int value, int positions) {
        return newConstantIntVector(value, positions, 0L);
    }

    public IntVector newConstantIntVector(int value, int positions, long preAdjustedBytes) {
        adjustBreaker(ConstantIntVector.RAM_BYTES_USED - preAdjustedBytes);
        var v = new ConstantIntVector(value, positions, this);
        assert v.ramBytesUsed() == ConstantIntVector.RAM_BYTES_USED;
        return v;
    }

    public FloatBlock.Builder newFloatBlockBuilder(int estimatedSize) {
        return new FloatBlockBuilder(estimatedSize, this);
    }

    public final FloatBlock newFloatArrayBlock(float[] values, int pc, int[] firstValueIndexes, BitSet nulls, MvOrdering mvOrdering) {
        return newFloatArrayBlock(values, pc, firstValueIndexes, nulls, mvOrdering, 0L);
    }

    public FloatBlock newFloatArrayBlock(float[] values, int pc, int[] fvi, BitSet nulls, MvOrdering mvOrdering, long preAdjustedBytes) {
        var b = new FloatArrayBlock(values, pc, fvi, nulls, mvOrdering, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    public FloatVector.Builder newFloatVectorBuilder(int estimatedSize) {
        return new FloatVectorBuilder(estimatedSize, this);
    }

    /**
     * Build a {@link FloatVector.FixedBuilder} that never grows.
     */
    public FloatVector.FixedBuilder newFloatVectorFixedBuilder(int size) {
        return new FloatVectorFixedBuilder(size, this);
    }

    public final FloatVector newFloatArrayVector(float[] values, int positionCount) {
        return newFloatArrayVector(values, positionCount, 0L);
    }

    public FloatVector newFloatArrayVector(float[] values, int positionCount, long preAdjustedBytes) {
        var b = new FloatArrayVector(values, positionCount, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    public final FloatBlock newConstantFloatBlockWith(float value, int positions) {
        return newConstantFloatBlockWith(value, positions, 0L);
    }

    public FloatBlock newConstantFloatBlockWith(float value, int positions, long preAdjustedBytes) {
        return newConstantFloatVector(value, positions, preAdjustedBytes).asBlock();
    }

    public final FloatVector newConstantFloatVector(float value, int positions) {
        return newConstantFloatVector(value, positions, 0L);
    }

    public FloatVector newConstantFloatVector(float value, int positions, long preAdjustedBytes) {
        adjustBreaker(ConstantFloatVector.RAM_BYTES_USED - preAdjustedBytes);
        var v = new ConstantFloatVector(value, positions, this);
        assert v.ramBytesUsed() == ConstantFloatVector.RAM_BYTES_USED;
        return v;
    }

    public final LongBlock.Builder newLongBlockBuilder(int estimatedSize) {
        return newLongBlockBuilder(estimatedSize, false);
    }

    /**
     * @param enablePooling Use this for short-lived blocks to let the driver reuse the backing arrays
     */
    public LongBlock.Builder newLongBlockBuilder(int estimatedSize, boolean enablePooling) {
        return new LongBlockBuilder(estimatedSize, this, enablePooling && localPool != null);
    }

    public final LongBlock newLongArrayBlock(long[] values, int pc, int[] firstValueIndexes, BitSet nulls, MvOrdering mvOrdering) {
        return newLongArrayBlock(values, pc, firstValueIndexes, nulls, mvOrdering, 0L);
    }

    public LongBlock newLongArrayBlock(long[] values, int pc, int[] fvi, BitSet nulls, MvOrdering mvOrdering, long preAdjustedBytes) {
        var b = new LongArrayBlock(values, pc, fvi, nulls, mvOrdering, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    public LongVector.Builder newLongVectorBuilder(int estimatedSize) {
        return new LongVectorBuilder(estimatedSize, this);
    }

    /**
     * Build a {@link LongVector.FixedBuilder} that never grows.
     */
    public final LongVector.FixedBuilder newLongVectorFixedBuilder(int size) {
        return newLongVectorFixedBuilder(size, false);
    }

    /**
     * @param enablePooling Use this for short-lived vectors to let the driver reuse the backing array
     */
    public LongVector.FixedBuilder newLongVectorFixedBuilder(int size, boolean enablePooling) {
        return new LongVectorFixedBuilder(size, this, enablePooling && localPool != null);
    }

    public final LongVector newLongArrayVector(long[] values, int positionCount) {
        return newLongArrayVector(values, positionCount, 0L);
    }

    public LongVector newLongArrayVector(long[] values, int positionCount, long preAdjustedBytes) {
        var b = new LongArrayVector(values, positionCount, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    /**
     * Creates a new {@link LongVector} backed by a {@code byte[]}. Nothing is checked here: the caller must only use this
     * when the source range fits in a signed byte, as for example when the decoder knows the minimum and maximum of the
     * values, and must have narrowed the values without loss.
     */
    public final LongVector newLongArrayVector(byte[] values, int positionCount) {
        return newLongArrayVector(values, positionCount, 0L);
    }

    /**
     * Like {@link #newLongArrayVector(byte[], int)}, where the caller has already pre-adjusted a number of bytes with the
     * factory's breaker.
     */
    public LongVector newLongArrayVector(byte[] values, int positionCount, long preAdjustedBytes) {
        var b = new LongByteArrayVector(values, positionCount, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    /**
     * Creates a new {@link LongVector} backed by a {@code short[]}. Nothing is checked here: the caller must only use this
     * when the source range fits in a signed short and must have narrowed the values without loss.
     */
    public final LongVector newLongArrayVector(short[] values, int positionCount) {
        return newLongArrayVector(values, positionCount, 0L);
    }

    /**
     * Like {@link #newLongArrayVector(short[], int)}, where the caller has already pre-adjusted a number of bytes with the
     * factory's breaker.
     */
    public LongVector newLongArrayVector(short[] values, int positionCount, long preAdjustedBytes) {
        var b = new LongShortArrayVector(values, positionCount, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    /**
     * Creates a new {@link LongVector} backed by an {@code int[]}. Nothing is checked here: the caller must only use this
     * when the source range fits in a signed int and must have narrowed the values without loss.
     */
    public final LongVector newLongArrayVector(int[] values, int positionCount) {
        return newLongArrayVector(values, positionCount, 0L);
    }

    /**
     * Like {@link #newLongArrayVector(int[], int)}, where the caller has already pre-adjusted a number of bytes with the
     * factory's breaker.
     */
    public LongVector newLongArrayVector(int[] values, int positionCount, long preAdjustedBytes) {
        var b = new LongIntArrayVector(values, positionCount, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    public final LongBlock newConstantLongBlockWith(long value, int positions) {
        return newConstantLongBlockWith(value, positions, 0L);
    }

    public LongBlock newConstantLongBlockWith(long value, int positions, long preAdjustedBytes) {
        return newConstantLongVector(value, positions, preAdjustedBytes).asBlock();
    }

    public final LongVector newConstantLongVector(long value, int positions) {
        return newConstantLongVector(value, positions, 0L);
    }

    public LongVector newConstantLongVector(long value, int positions, long preAdjustedBytes) {
        adjustBreaker(ConstantLongVector.RAM_BYTES_USED - preAdjustedBytes);
        var v = new ConstantLongVector(value, positions, this);
        assert v.ramBytesUsed() == ConstantLongVector.RAM_BYTES_USED;
        return v;
    }

    public final DoubleBlock.Builder newDoubleBlockBuilder(int estimatedSize) {
        return newDoubleBlockBuilder(estimatedSize, false);
    }

    /**
     * @param enablePooling Use this for short-lived blocks to let the driver reuse the backing arrays
     */
    public DoubleBlock.Builder newDoubleBlockBuilder(int estimatedSize, boolean enablePooling) {
        return new DoubleBlockBuilder(estimatedSize, this, enablePooling && localPool != null);
    }

    public final DoubleBlock newDoubleArrayBlock(double[] values, int pc, int[] firstValueIndexes, BitSet nulls, MvOrdering mvOrdering) {
        return newDoubleArrayBlock(values, pc, firstValueIndexes, nulls, mvOrdering, 0L);

    }

    public DoubleBlock newDoubleArrayBlock(double[] values, int pc, int[] fvi, BitSet nulls, MvOrdering mvOrdering, long preAdjustedBytes) {
        var b = new DoubleArrayBlock(values, pc, fvi, nulls, mvOrdering, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    public DoubleVector.Builder newDoubleVectorBuilder(int estimatedSize) {
        return new DoubleVectorBuilder(estimatedSize, this);
    }

    /**
     * Build a {@link DoubleVector.FixedBuilder} that never grows.
     */
    public final DoubleVector.FixedBuilder newDoubleVectorFixedBuilder(int size) {
        return newDoubleVectorFixedBuilder(size, false);
    }

    /**
     * @param enablePooling Use this for short-lived vectors to let the driver reuse the backing array
     */
    public DoubleVector.FixedBuilder newDoubleVectorFixedBuilder(int size, boolean enablePooling) {
        return new DoubleVectorFixedBuilder(size, this, enablePooling && localPool != null);
    }

    public final DoubleVector newDoubleArrayVector(double[] values, int positionCount) {
        return newDoubleArrayVector(values, positionCount, 0L);
    }

    public DoubleVector newDoubleArrayVector(double[] values, int positionCount, long preAdjustedBytes) {
        var b = new DoubleArrayVector(values, positionCount, this);
        adjustBreaker(b.ramBytesUsed() - preAdjustedBytes);
        return b;
    }

    public final DoubleBlock newConstantDoubleBlockWith(double value, int positions) {
        return newConstantDoubleBlockWith(value, positions, 0L);
    }

    public DoubleBlock newConstantDoubleBlockWith(double value, int positions, long preAdjustedBytes) {
        return newConstantDoubleVector(value, positions, preAdjustedBytes).asBlock();
    }

    public final DoubleVector newConstantDoubleVector(double value, int positions) {
        return newConstantDoubleVector(value, positions, 0L);
    }

    public DoubleVector newConstantDoubleVector(double value, int positions, long preAdjustedBytes) {
        adjustBreaker(ConstantDoubleVector.RAM_BYTES_USED - preAdjustedBytes);
        var v = new ConstantDoubleVector(value, positions, this);
        assert v.ramBytesUsed() == ConstantDoubleVector.RAM_BYTES_USED;
        return v;
    }

    public BytesRefBlock.Builder newBytesRefBlockBuilder(int estimatedSize) {
        return new BytesRefBlockBuilder(estimatedSize, bigArrays, this);
    }

    /**
     * Creates a {@link BytesRefBlock.Builder} with a byte-level storage hint. The hint
     * pre-sizes the internal byte buffer so that columns with known payload size (e.g.
     * from Parquet column-chunk metadata) avoid repeated grow-on-demand resizes.
     */
    public BytesRefBlock.Builder newBytesRefBlockBuilder(int estimatedSize, long byteHint) {
        return new BytesRefBlockBuilder(estimatedSize, bigArrays, this, byteHint);
    }

    public BytesRefBlock newBytesRefArrayBlock(BytesRefArray values, int pc, int[] firstValueIndexes, BitSet nulls, MvOrdering mvOrdering) {
        var b = new BytesRefArrayBlock(values, pc, firstValueIndexes, nulls, mvOrdering, this);
        adjustBreaker(b.ramBytesUsed() - values.bigArraysRamBytesUsed());
        return b;
    }

    public BytesRefVector.Builder newBytesRefVectorBuilder(int estimatedSize) {
        return new BytesRefVectorBuilder(estimatedSize, bigArrays, this);
    }

    public BytesRefVector newBytesRefArrayVector(BytesRefArray values, int positionCount) {
        var b = new BytesRefArrayVector(values, positionCount, this);
        adjustBreaker(b.ramBytesUsed() - values.bigArraysRamBytesUsed());
        return b;
    }

    /**
     * Create a {@link BytesRefVector} directly from an array of bytes and integers for offsets
     */
    public BytesRefVector newDirectBytesRefVector(byte[] bytes, int[] startOffsets, int positionCount, long preAdjustedBytes) {
        var v = new DirectBytesRefVector(bytes, startOffsets, positionCount, this);
        adjustBreaker(v.ramBytesUsed() - preAdjustedBytes);
        return v;
    }

    public BytesRefBlock newConstantBytesRefBlockWith(BytesRef value, int positions) {
        return newConstantBytesRefVector(value, positions).asBlock();
    }

    public BytesRefVector newConstantBytesRefVector(BytesRef value, int positions) {
        long preadjusted = ConstantBytesRefVector.ramBytesEstimated(value, bytesRefRamOverestimateThreshold, bytesRefRamOverestimateFactor);
        adjustBreaker(preadjusted);
        var v = new ConstantBytesRefVector(BytesRef.deepCopyOf(value), positions, this);
        assert v.ramBytesUsed() == preadjusted;
        return v;
    }

    /**
     * Builds a constant vector from a value read through a cursor. Asks the breaker for the copy before
     * allocating it, then fills it straight from the cursor's pages. Consumes the cursor.
     */
    public BytesRefVector newConstantBytesRefVector(PagedBytesCursor value, int positions) {
        int length = value.remaining();
        long preadjusted = ConstantBytesRefVector.ramBytesEstimated(
            length,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor
        );
        adjustBreaker(preadjusted);
        byte[] bytes = new byte[length];
        BytesRef chunk = new BytesRef();
        int copied = 0;
        while (value.remaining() > 0) {
            value.readPageChunk(chunk);
            System.arraycopy(chunk.bytes, chunk.offset, bytes, copied, chunk.length);
            copied += chunk.length;
        }
        var v = new ConstantBytesRefVector(new BytesRef(bytes), positions, this);
        assert v.ramBytesUsed() == preadjusted;
        return v;
    }

    public Block newConstantNullBlock(int positions) {
        var b = new ConstantNullBlock(positions, this);
        adjustBreaker(b.ramBytesUsed());
        return b;
    }

    /**
     * Create a {@link IntVector} that includes a range of integers from startInclusive (inclusive) to endExclusive (exclusive).
     */
    public IntVector newIntRangeVector(int startInclusive, int endExclusive) {
        IntRangeVector v = new IntRangeVector(this, startInclusive, endExclusive);
        adjustBreaker(v.ramBytesUsed());
        return v;
    }

    public AggregateMetricDoubleBlockBuilder newAggregateMetricDoubleBlockBuilder(int estimatedSize) {
        return new AggregateMetricDoubleBlockBuilder(estimatedSize, this);
    }

    public AggregateMetricDoubleBlock newAggregateMetricDoubleBlock(Block minBlock, Block maxBlock, Block sumBlock, Block countBlock) {
        return new AggregateMetricDoubleArrayBlock(
            (DoubleBlock) minBlock,
            (DoubleBlock) maxBlock,
            (DoubleBlock) sumBlock,
            (IntBlock) countBlock
        );
    }

    public final AggregateMetricDoubleBlock newConstantAggregateMetricDoubleBlock(
        AggregateMetricDoubleBlockBuilder.AggregateMetricDoubleLiteral value,
        int positions
    ) {
        try (AggregateMetricDoubleBlockBuilder builder = newAggregateMetricDoubleBlockBuilder(positions)) {
            for (int i = 0; i < positions; i++) {
                if (value.min() != null) {
                    builder.min().appendDouble(value.min());
                } else {
                    builder.min().appendNull();
                }
                if (value.max() != null) {
                    builder.max().appendDouble(value.max());
                } else {
                    builder.max().appendNull();
                }
                if (value.sum() != null) {
                    builder.sum().appendDouble(value.sum());
                } else {
                    builder.sum().appendNull();
                }
                if (value.count() != null) {
                    builder.count().appendInt(value.count());
                } else {
                    builder.count().appendNull();
                }
            }
            return builder.build();
        }
    }

    public BlockLoader.Block newAggregateMetricDoubleBlockFromDocValues(
        DoubleBlock minBlock,
        DoubleBlock maxBlock,
        DoubleBlock sumBlock,
        IntBlock countBlock
    ) {
        return new AggregateMetricDoubleArrayBlock(minBlock, maxBlock, sumBlock, countBlock);
    }

    public ExponentialHistogramBlockBuilder newExponentialHistogramBlockBuilder(int estimatedSize) {
        return new ExponentialHistogramBlockBuilder(estimatedSize, this);
    }

    public TDigestBlockBuilder newTDigestBlockBuilder(int estimatedSize) {
        return new TDigestBlockBuilder(estimatedSize, this);
    }

    public ExponentialHistogramBlock newConstantExponentialHistogramBlock(ExponentialHistogram value, int positionCount) {
        return ExponentialHistogramArrayBlock.createConstant(value, positionCount, this);
    }

    public TDigestBlock newConstantTDigestBlock(TDigestHolder value, int positions) {
        return TDigestArrayBlock.createConstant(value, positions, this);
    }

    public TDigestBlock newConstantTDigestBlockWith(TDigestHolder value, int positions) {
        // TODO: how is the "with" variant meant to be different?
        return TDigestArrayBlock.createConstant(value, positions, this);
    }

    public BlockLoader.Block newExponentialHistogramBlockFromDocValues(
        DoubleBlock minima,
        DoubleBlock maxima,
        DoubleBlock sums,
        DoubleBlock valueCounts,
        DoubleBlock zeroThresholds,
        BytesRefBlock encodedHistograms
    ) {
        return new ExponentialHistogramArrayBlock(
            encodedHistograms,
            minima,
            maxima,
            sums,
            valueCounts,
            zeroThresholds,
            encodedHistograms.getPositionCount(),
            null
        );
    }

    public BlockLoader.Block newTDigestBlockFromDocValues(
        BytesRefBlock encodedDigests,
        DoubleBlock minima,
        DoubleBlock maxima,
        DoubleBlock sums,
        LongBlock counts
    ) {
        return new TDigestArrayBlock(encodedDigests, minima, maxima, sums, counts, encodedDigests.getPositionCount(), null);
    }

    public AggregateMetricDoubleBlock newAggregateMetricDoubleBlock(
        double[] minValues,
        double[] maxValues,
        double[] sumValues,
        int[] countValues,
        int positions
    ) {
        DoubleBlock min = newDoubleArrayVector(minValues, positions).asBlock();
        DoubleBlock max = newDoubleArrayVector(maxValues, positions).asBlock();
        DoubleBlock sum = newDoubleArrayVector(sumValues, positions).asBlock();
        IntBlock count = newIntArrayVector(countValues, positions).asBlock();
        return new AggregateMetricDoubleArrayBlock(min, max, sum, count);
    }

    public LongRangeBlockBuilder newLongRangeBlockBuilder(int estimatedSize) {
        return new LongRangeBlockBuilder(estimatedSize, this);
    }

    public LongRangeBlock newConstantLongRangeBlockWith(LongRangeBlockBuilder.LongRange value, int positions) {
        LongBlock fromBlock = null;
        LongBlock toBlock = null;
        boolean success = false;
        try {
            fromBlock = newConstantLongBlockWith(value.from(), positions);
            toBlock = newConstantLongBlockWith(value.to(), positions);
            var block = new LongRangeArrayBlock(fromBlock, toBlock);
            success = true;
            return block;
        } finally {
            if (success == false) {
                Releasables.closeExpectNoException(fromBlock, toBlock);
            }
        }
    }

    public DoubleRangeBlockBuilder newDoubleRangeBlockBuilder(int estimatedSize) {
        return new DoubleRangeBlockBuilder(estimatedSize, this);
    }

    public DoubleRangeBlock newConstantDoubleRangeBlockWith(DoubleRangeBlockBuilder.DoubleRange value, int positions) {
        DoubleBlock fromBlock = null;
        DoubleBlock toBlock = null;
        boolean success = false;
        try {
            fromBlock = newConstantDoubleBlockWith(value.from(), positions);
            toBlock = newConstantDoubleBlockWith(value.to(), positions);
            var block = new DoubleRangeArrayBlock(fromBlock, toBlock);
            success = true;
            return block;
        } finally {
            if (success == false) {
                Releasables.closeExpectNoException(fromBlock, toBlock);
            }
        }
    }

    /**
     * Returns the maximum number of bytes that a Block should be backed by a primitive array before switching to using BigArrays.
     */
    public long maxPrimitiveArrayBytes() {
        return maxPrimitiveArrayBytes;
    }

    static ByteSizeValue defaultLocalBreakerOverReserved(ByteSizeValue heapSize) {
        if (heapSize.getBytes() < ByteSizeValue.ofGb(4).getBytes()) {
            return ByteSizeValue.ofKb(8);
        }
        if (heapSize.getBytes() < ByteSizeValue.ofGb(8).getBytes()) {
            return ByteSizeValue.ofKb(128);
        }
        return ByteSizeValue.ofKb(512);
    }

    static ByteSizeValue defaultLocalBreakerMaxOverReserved(ByteSizeValue heapSize) {
        if (heapSize.getBytes() < ByteSizeValue.ofGb(4).getBytes()) {
            return ByteSizeValue.ofKb(512);
        }
        if (heapSize.getBytes() < ByteSizeValue.ofGb(8).getBytes()) {
            return ByteSizeValue.ofMb(2);
        }
        return ByteSizeValue.ofMb(4);
    }

    public boolean hasLocalPool() {
        return localPool != null;
    }

    public final long[] acquireLongs(int size) {
        final long[] arr = localPool != null ? localPool.pollLongs(size) : null;
        if (arr != null) {
            return arr;
        }
        breaker.addEstimateBytesAndMaybeBreak(LocalArrayPool.usedBytesForLongs(size), "<esql_block_factory>");
        return new long[size];
    }

    public final void recycleLongs(long[] values) {
        if (localPool != null) {
            localPool.recycleLongs(values);
        } else {
            breaker.addWithoutBreaking(-LocalArrayPool.usedBytesForLongs(values.length));
        }
    }

    public final int[] acquireInts(int size) {
        final int[] arr = localPool != null ? localPool.pollInts(size) : null;
        if (arr != null) {
            return arr;
        }
        breaker.addEstimateBytesAndMaybeBreak(LocalArrayPool.usedBytesForInts(size), "<esql_block_factory>");
        return new int[size];
    }

    public final void recycleInts(int[] values) {
        if (localPool != null) {
            localPool.recycleInts(values);
        } else {
            breaker.addWithoutBreaking(-LocalArrayPool.usedBytesForInts(values.length));
        }
    }

    public final byte[] acquireBytes(int size) {
        final byte[] arr = localPool != null ? localPool.pollBytes(size) : null;
        if (arr != null) {
            return arr;
        }
        breaker.addEstimateBytesAndMaybeBreak(size, "<esql_block_factory>");
        return new byte[size];
    }

    public final void recycleBytes(byte[] values) {
        if (localPool != null) {
            localPool.recycleBytes(values);
        } else {
            breaker.addWithoutBreaking(-values.length);
        }
    }

    public final double[] acquireDoubles(int size) {
        final double[] arr = localPool != null ? localPool.pollDoubles(size) : null;
        if (arr != null) {
            return arr;
        }
        breaker.addEstimateBytesAndMaybeBreak(LocalArrayPool.usedBytesForDoubles(size), "<esql_block_factory>");
        return new double[size];
    }

    public final void recycleDoubles(double[] values) {
        if (localPool != null) {
            localPool.recycleDoubles(values);
        } else {
            breaker.addWithoutBreaking(-LocalArrayPool.usedBytesForDoubles(values.length));
        }
    }
}
