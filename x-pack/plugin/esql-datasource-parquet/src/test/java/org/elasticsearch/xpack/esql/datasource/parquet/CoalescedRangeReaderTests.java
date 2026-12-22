/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasource.parquet.CoalescedRangeReader.ByteRange;
import org.elasticsearch.xpack.esql.datasource.parquet.CoalescedRangeReader.CoalescedRangeResult;
import org.elasticsearch.xpack.esql.datasource.parquet.CoalescedRangeReader.MergedRange;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.cache.DiskSlabByteCache;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.HeapFootprint;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIoAffinity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;

public class CoalescedRangeReaderTests extends ESTestCase {

    private CircuitBreaker breaker;

    @Before
    public void initAllocator() {
        // A real (limited) breaker rather than a noop one so breaker.getUsed() is the ground-truth
        // leak signal - a NoopCircuitBreaker reports 0 unconditionally and would hide a leak.
        breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(16));
    }

    @After
    public void assertNoOutstandingMemory() {
        // Global leak net: whatever each test did, no coalesced buffer may remain charged.
        assertEquals("circuit breaker still holds bytes at teardown", 0L, breaker.getUsed());
    }

    public void testMergeAdjacentRanges() {
        List<ByteRange> ranges = List.of(new ByteRange(0, 100), new ByteRange(100, 200), new ByteRange(300, 50));
        // gap=0 means adjacent ranges (gap==0) are merged; all three are contiguous
        List<MergedRange> merged = CoalescedRangeReader.mergeRanges(ranges, 0);
        assertEquals(1, merged.size());
        assertEquals(0, merged.get(0).offset());
        assertEquals(350, merged.get(0).length());
        assertEquals(3, merged.get(0).constituents().size());
    }

    public void testMergeOverlappingRanges() {
        List<ByteRange> ranges = List.of(new ByteRange(0, 150), new ByteRange(100, 200));
        List<MergedRange> merged = CoalescedRangeReader.mergeRanges(ranges, 0);
        assertEquals(1, merged.size());
        assertEquals(0, merged.get(0).offset());
        assertEquals(300, merged.get(0).length());
    }

    public void testMergeWithGapBelowThreshold() {
        List<ByteRange> ranges = List.of(new ByteRange(0, 100), new ByteRange(200, 100));
        List<MergedRange> merged = CoalescedRangeReader.mergeRanges(ranges, 200);
        assertEquals(1, merged.size());
        assertEquals(0, merged.get(0).offset());
        assertEquals(300, merged.get(0).length());
    }

    public void testMergeWithGapAboveThreshold() {
        List<ByteRange> ranges = List.of(new ByteRange(0, 100), new ByteRange(200, 100));
        List<MergedRange> merged = CoalescedRangeReader.mergeRanges(ranges, 50);
        assertEquals(2, merged.size());
    }

    /**
     * Pre-warm coalescing: gap must be at most the remaining waste budget (useful minus holes
     * already merged, and at most {@link CoalescedRangeReader#DEFAULT_MAX_COALESCE_GAP}).
     * Adjacent small ranges merge; a gap larger than remaining waste does not, even under 1 MiB.
     */
    public void testPreWarmMergeBoundsWasteToUsefulBytes() {
        List<ByteRange> adjacent = List.of(new ByteRange(0, 100), new ByteRange(150, 100));
        List<MergedRange> mergedAdjacent = CoalescedRangeReader.mergeRanges(adjacent, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP, true);
        assertEquals(1, mergedAdjacent.size());
        assertEquals(0, mergedAdjacent.get(0).offset());
        assertEquals(250, mergedAdjacent.get(0).length());

        List<ByteRange> largeGap = List.of(new ByteRange(0, 100), new ByteRange(100 + 200_000, 100));
        List<MergedRange> mergedLargeGap = CoalescedRangeReader.mergeRanges(largeGap, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP, true);
        assertEquals(2, mergedLargeGap.size());
        List<MergedRange> defaultMerge = CoalescedRangeReader.mergeRanges(largeGap, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP);
        assertEquals("1 MiB gap rule still merges these index-sized ranges", 1, defaultMerge.size());

        List<ByteRange> gapEqualsUseful = List.of(new ByteRange(0, 100), new ByteRange(200, 100));
        assertEquals(1, CoalescedRangeReader.mergeRanges(gapEqualsUseful, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP, true).size());
        List<ByteRange> gapJustOverUseful = List.of(new ByteRange(0, 100), new ByteRange(201, 100));
        assertEquals(2, CoalescedRangeReader.mergeRanges(gapJustOverUseful, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP, true).size());

        // Overlapping constituents cover 150 unique bytes, not 200. A following 151-byte gap
        // must refuse; a summed-length usefulBytes of 200 would incorrectly admit it.
        List<ByteRange> overlapThenGap = List.of(new ByteRange(0, 100), new ByteRange(50, 100), new ByteRange(301, 50));
        List<MergedRange> mergedOverlap = CoalescedRangeReader.mergeRanges(
            overlapThenGap,
            CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP,
            true
        );
        assertEquals(2, mergedOverlap.size());
        assertEquals(150, mergedOverlap.get(0).length());
        assertEquals(301, mergedOverlap.get(1).offset());

        // Equal gaps of 100 stay at most 2× (remaining waste budget stays 100). A growing
        // 100, 200, 300 chain must split: capping at cumulative usefulBytes would admit it.
        List<ByteRange> equalGaps = List.of(
            new ByteRange(0, 100),
            new ByteRange(200, 100),
            new ByteRange(400, 100),
            new ByteRange(600, 100)
        );
        List<MergedRange> mergedEqual = CoalescedRangeReader.mergeRanges(equalGaps, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP, true);
        assertEquals(1, mergedEqual.size());
        assertEquals(700, mergedEqual.get(0).length());

        List<ByteRange> growingGaps = List.of(
            new ByteRange(0, 100),
            new ByteRange(200, 100),
            new ByteRange(500, 100),
            new ByteRange(900, 100)
        );
        List<MergedRange> mergedGrowing = CoalescedRangeReader.mergeRanges(
            growingGaps,
            CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP,
            true
        );
        assertEquals(3, mergedGrowing.size());
        assertEquals(300, mergedGrowing.get(0).length());
        assertEquals(500, mergedGrowing.get(1).offset());
        assertEquals(900, mergedGrowing.get(2).offset());
    }

    /**
     * Seeded random ranges: holes in each merged group stay at most unique useful bytes,
     * the 8 MiB cap holds unless a group is one constituent, and every input is in exactly
     * one group.
     */
    public void testPreWarmMergePropertyHolesAtMostUseful() {
        int n = randomIntBetween(2, 24);
        List<ByteRange> ranges = new ArrayList<>(n + 4);
        for (int i = 0; i < n; i++) {
            ranges.add(new ByteRange(randomLongBetween(0, 2_000_000), randomLongBetween(1, 80_000)));
        }
        ByteRange base = ranges.get(0);
        ranges.add(new ByteRange(base.offset(), base.length()));
        ranges.add(new ByteRange(base.offset() + base.length() / 2, Math.max(1L, base.length())));
        ranges.add(new ByteRange(base.offset() - Math.min(base.offset(), 10), base.length() + 20));
        ranges.add(new ByteRange(base.offset() + Math.min(1L, base.length() - 1), Math.max(1L, base.length() / 4)));

        List<MergedRange> merged = CoalescedRangeReader.mergeRanges(ranges, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP, true);
        int covered = 0;
        for (MergedRange group : merged) {
            long useful = uniqueCoveredBytes(group.constituents());
            long holes = group.length() - useful;
            assertTrue("holes " + holes + " exceed useful " + useful + " in " + group, holes <= useful);
            if (group.constituents().size() > 1) {
                assertTrue(group.length() <= CoalescedRangeReader.MAX_MERGED_RANGE_BYTES);
            }
            covered += group.constituents().size();
        }
        assertEquals(ranges.size(), covered);
        for (ByteRange range : ranges) {
            assertEquals(1L, merged.stream().filter(group -> group.constituents().contains(range)).count());
        }
    }

    private static long uniqueCoveredBytes(List<ByteRange> constituents) {
        List<ByteRange> sorted = new ArrayList<>(constituents);
        sorted.sort(Comparator.comparingLong(ByteRange::offset));
        long covered = 0L;
        long cursor = Long.MIN_VALUE;
        for (ByteRange range : sorted) {
            long start = Math.max(range.offset(), cursor);
            if (range.end() > start) {
                covered += range.end() - start;
                cursor = range.end();
            }
        }
        return covered;
    }

    /**
     * The waste bound must not add requests where the plain gap rule wastes little: contiguous
     * ranges (full projection) and ranges at least as long as the gap limit (large row groups)
     * merge the same either way.
     */
    public void testBoundedMergeMatchesUnboundedForContiguousAndLargeRanges() {
        long maxGap = CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP;
        List<ByteRange> contiguous = new ArrayList<>();
        List<ByteRange> large = new ArrayList<>();
        long contiguousEnd = randomLongBetween(0, 1024);
        long largeEnd = contiguousEnd;
        for (int i = randomIntBetween(2, 40); i > 0; i--) {
            contiguous.add(new ByteRange(contiguousEnd, randomLongBetween(1, 2 * maxGap)));
            contiguousEnd = contiguous.getLast().end();
            // Gaps on both sides of the limit, so groups both merge and split.
            large.add(new ByteRange(largeEnd + randomLongBetween(0, 2 * maxGap), randomLongBetween(maxGap, 3 * maxGap)));
            largeEnd = large.getLast().end();
        }
        assertEquals(CoalescedRangeReader.mergeRanges(contiguous, maxGap), CoalescedRangeReader.mergeRanges(contiguous, maxGap, true));
        assertEquals(CoalescedRangeReader.mergeRanges(large, maxGap), CoalescedRangeReader.mergeRanges(large, maxGap, true));
    }

    public void testReadCoalescedSyncBoundsWasteToUseful() throws Exception {
        byte[] data = sequentialBytes(2048);
        // The 900-byte hole exceeds the 100 useful bytes before it.
        List<ByteRange> ranges = List.of(new ByteRange(0, 100), new ByteRange(1000, 100));
        for (boolean bound : new boolean[] { false, true }) {
            CountingStorage storage = new CountingStorage(data);
            CoalescedRangeResult result = CoalescedRangeReader.readCoalescedSync(
                storage,
                ranges,
                CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP,
                breaker,
                null,
                null,
                ParquetIoWatermark.ByteGate.UNGATED,
                null,
                bound
            );
            try {
                assertEquals(bound ? 2 : 1, storage.syncGets.get());
                assertEquals(bound ? 2 * HeapFootprint.byteArrayBytes(100) : HeapFootprint.byteArrayBytes(1100), breaker.getUsed());
                assertRangeEquals(data, result.ranges().get(ranges.get(1)), 1000, 100);
            } finally {
                result.release().close();
            }
        }
    }

    public void testMergeSingleRange() {
        List<ByteRange> ranges = List.of(new ByteRange(500, 200));
        List<MergedRange> merged = CoalescedRangeReader.mergeRanges(ranges, 1024);
        assertEquals(1, merged.size());
        assertEquals(500, merged.get(0).offset());
        assertEquals(200, merged.get(0).length());
    }

    public void testMergeUnsortedRanges() {
        List<ByteRange> ranges = List.of(new ByteRange(300, 50), new ByteRange(0, 100), new ByteRange(100, 200));
        // All three are contiguous [0,100) [100,300) [300,350) -> one merged range
        List<MergedRange> merged = CoalescedRangeReader.mergeRanges(ranges, 0);
        assertEquals(1, merged.size());
        assertEquals(0, merged.get(0).offset());
        assertEquals(350, merged.get(0).length());
    }

    public void testMergeRangesCapsGroupsWithoutSplittingConstituents() {
        long constituentSize = CoalescedRangeReader.MAX_MERGED_RANGE_BYTES / 4;
        List<ByteRange> ranges = List.of(
            new ByteRange(0, constituentSize),
            new ByteRange(constituentSize, constituentSize),
            new ByteRange(2 * constituentSize, constituentSize),
            new ByteRange(3 * constituentSize, constituentSize),
            new ByteRange(4 * constituentSize, constituentSize)
        );

        List<MergedRange> merged = CoalescedRangeReader.mergeRanges(ranges, 0);

        assertEquals(2, merged.size());
        assertEquals(CoalescedRangeReader.MAX_MERGED_RANGE_BYTES, merged.get(0).length());
        assertEquals(constituentSize, merged.get(1).length());
        assertEquals(ranges.subList(0, 4), merged.get(0).constituents());
        assertEquals(List.of(ranges.get(4)), merged.get(1).constituents());
        for (ByteRange range : ranges) {
            assertEquals(1L, merged.stream().filter(group -> group.constituents().contains(range)).count());
        }
    }

    public void testMergeRangesAlwaysAdmitsOversizedConstituent() {
        long oversized = CoalescedRangeReader.MAX_MERGED_RANGE_BYTES + 1;
        ByteRange first = new ByteRange(0, oversized);
        ByteRange second = new ByteRange(oversized, 10);

        List<MergedRange> merged = CoalescedRangeReader.mergeRanges(List.of(first, second), 0);

        assertEquals(2, merged.size());
        assertEquals(oversized, merged.get(0).length());
        assertEquals(List.of(first), merged.get(0).constituents());
        assertEquals(List.of(second), merged.get(1).constituents());
    }

    public void testMergeRangesKeepsDuplicateOffsetsTogetherPastCap() {
        long oversized = CoalescedRangeReader.MAX_MERGED_RANGE_BYTES + 1;
        ByteRange shortRange = new ByteRange(100, 10);
        ByteRange longRange = new ByteRange(100, oversized);

        for (List<ByteRange> ranges : List.of(List.of(shortRange, longRange), List.of(longRange, shortRange))) {
            List<MergedRange> merged = CoalescedRangeReader.mergeRanges(ranges, 0);
            assertEquals(1, merged.size());
            assertEquals(100L, merged.getFirst().offset());
            assertEquals(oversized, merged.getFirst().length());
            assertEquals(ranges, merged.getFirst().constituents());
        }
    }

    public void testMergeRangesStartsNewGroupAtOverlappingConstituentWhenCapped() {
        long cap = CoalescedRangeReader.MAX_MERGED_RANGE_BYTES;
        ByteRange first = new ByteRange(0, cap);
        ByteRange overlapping = new ByteRange(cap - 10, 20);

        List<MergedRange> merged = CoalescedRangeReader.mergeRanges(List.of(first, overlapping), 0);

        assertEquals(2, merged.size());
        assertEquals(0L, merged.get(0).offset());
        assertEquals(cap, merged.get(0).length());
        assertEquals(cap - 10, merged.get(1).offset());
        assertEquals(20L, merged.get(1).length());
    }

    public void testByteRangeRejectsInvalidBounds() {
        IllegalArgumentException negativeOffset = expectThrows(IllegalArgumentException.class, () -> new ByteRange(-1, 1));
        assertThat(negativeOffset.getMessage(), containsString("offset must be non-negative"));

        IllegalArgumentException negativeLength = expectThrows(IllegalArgumentException.class, () -> new ByteRange(0, -1));
        assertThat(negativeLength.getMessage(), containsString("length must be non-negative"));

        IllegalArgumentException overflow = expectThrows(IllegalArgumentException.class, () -> new ByteRange(Long.MAX_VALUE, 1));
        assertThat(overflow.getMessage(), containsString("overflows a long"));
    }

    public void testReadCoalescedSyncRejectsOversizedConstituentAsIllegalArgument() {
        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> CoalescedRangeReader.readCoalescedSync(null, List.of(new ByteRange(0, (long) Integer.MAX_VALUE + 1)), 0, breaker)
        );
        assertThat(exception.getMessage(), containsString("must fit in an int"));
    }

    /**
     * Two non-mergeable ranges: GET A fails immediately, GET B hangs until its handle is closed.
     * The first-failure winner must close B's handle before B completes, and the listener must
     * surface A's exception. Breaker returns to baseline (no leftover buffers).
     */
    public void testFirstFailureClosesSiblingInflightHandle() throws Exception {
        IOException aFailure = new IOException("GET A failed");
        AtomicBoolean bCancelled = new AtomicBoolean();
        CountDownLatch bStarted = new CountDownLatch(1);
        CountDownLatch listenerDone = new CountDownLatch(1);
        AtomicReference<Exception> error = new AtomicReference<>();

        StorageObject storage = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(new byte[0]);
            }

            @Override
            public InputStream newStream(long position, long length) {
                return new ByteArrayInputStream(new byte[(int) length]);
            }

            @Override
            public long length() {
                return 2_000_000;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://sibling-abort.parquet");
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                if (position == 0) {
                    listener.onFailure(aFailure);
                    return () -> {};
                }
                bStarted.countDown();
                return () -> {
                    bCancelled.set(true);
                    listener.onFailure(new IOException("GET B cancelled"));
                };
            }
        };

        List<ByteRange> ranges = List.of(new ByteRange(0, 10), new ByteRange(1_000_000, 10));
        CoalescedRangeReader.readCoalesced(storage, ranges, 0, breaker, Runnable::run, new ActionListener<>() {
            @Override
            public void onResponse(CoalescedRangeResult result) {
                result.release().close();
                listenerDone.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                error.set(e);
                listenerDone.countDown();
            }
        });

        assertTrue("GET B must start so its handle exists to cancel", bStarted.await(5, TimeUnit.SECONDS));
        assertTrue("sibling handle must be closed before B completes", bCancelled.get());
        assertTrue(listenerDone.await(5, TimeUnit.SECONDS));
        assertSame(aFailure, error.get());
        assertEquals("circuit breaker still holds bytes after sibling abort", 0L, breaker.getUsed());
    }

    public void testReadCoalescedParallelDispatch() throws Exception {
        byte[] data = new byte[1024];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i & 0xFF);
        }

        AtomicInteger asyncCallCount = new AtomicInteger();
        StorageObject storageObject = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) {
                return new ByteArrayInputStream(data, (int) position, (int) length);
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://test.parquet");
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                asyncCallCount.incrementAndGet();
                StorageObject.super.readBytesAsync(position, length, factory, executor, listener);
            }
        };

        // [0,100) and [100,300) are adjacent; [500,600) has gap=200 which exceeds maxCoalesceGap=50
        List<ByteRange> ranges = List.of(new ByteRange(0, 100), new ByteRange(100, 200), new ByteRange(500, 100));

        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<CoalescedRangeResult> resultRef = new AtomicReference<>();
        AtomicReference<Exception> failureRef = new AtomicReference<>();

        CoalescedRangeReader.readCoalesced(storageObject, ranges, 50, breaker, Runnable::run, new ActionListener<>() {
            @Override
            public void onResponse(CoalescedRangeResult result) {
                resultRef.set(result);
                latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                failureRef.set(e);
                latch.countDown();
            }
        });

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNull(failureRef.get());

        CoalescedRangeResult coalescedResult = resultRef.get();
        assertNotNull(coalescedResult);
        Releasable release = coalescedResult.release();
        try {
            Map<ByteRange, ByteBuffer> results = coalescedResult.ranges();
            assertEquals(3, results.size());

            // Adjacent ranges [0,100) and [100,300) should be merged into one async call
            // Range [500,600) is separate -> 2 async calls total
            assertEquals(2, asyncCallCount.get());

            ByteBuffer buf0 = results.get(new ByteRange(0, 100));
            assertNotNull(buf0);
            assertEquals(100, buf0.remaining());
            assertEquals((byte) 0, buf0.get(0));

            ByteBuffer buf1 = results.get(new ByteRange(100, 200));
            assertNotNull(buf1);
            assertEquals(200, buf1.remaining());
            assertEquals((byte) 100, buf1.get(0));

            ByteBuffer buf2 = results.get(new ByteRange(500, 100));
            assertNotNull(buf2);
            assertEquals(100, buf2.remaining());
            assertEquals((byte) (500 & 0xFF), buf2.get(0));
        } finally {
            release.close();
        }
    }

    public void testReadCoalescedNeverAllocatesAboveCapForOrdinaryConstituents() throws Exception {
        long constituentSize = CoalescedRangeReader.MAX_MERGED_RANGE_BYTES / 4;
        List<ByteRange> ranges = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ranges.add(new ByteRange(i * constituentSize, constituentSize));
        }
        List<Long> requestLengths = new ArrayList<>();
        StorageObject storageObject = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException("async path only");
            }

            @Override
            public long length() {
                return 5 * constituentSize;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://wide.parquet");
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                requestLengths.add(length);
                try {
                    DirectReadBuffer buffer = factory.allocateWritableWindow((int) length);
                    listener.onResponse(buffer);
                } catch (Exception e) {
                    listener.onFailure(e);
                }
            }
        };
        LimitedBreaker wideBreaker = new LimitedBreaker("wide", ByteSizeValue.ofMb(32));
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<CoalescedRangeResult> result = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();

        CoalescedRangeReader.readCoalesced(storageObject, ranges, 0, wideBreaker, Runnable::run, new ActionListener<>() {
            @Override
            public void onResponse(CoalescedRangeResult response) {
                result.set(response);
                latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                failure.set(e);
                latch.countDown();
            }
        });

        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertNull(failure.get());
        assertNotNull(result.get());
        try {
            assertEquals(List.of(CoalescedRangeReader.MAX_MERGED_RANGE_BYTES, constituentSize), requestLengths);
            assertTrue(requestLengths.stream().allMatch(length -> length <= CoalescedRangeReader.MAX_MERGED_RANGE_BYTES));
        } finally {
            result.get().release().close();
        }
        assertEquals(0L, wideBreaker.getUsed());
    }

    public void testReadCoalescedEmptyRanges() throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<CoalescedRangeResult> resultRef = new AtomicReference<>();

        // null StorageObject is safe here: the empty-ranges path returns before any I/O
        CoalescedRangeReader.readCoalesced(null, List.of(), 0, breaker, Runnable::run, new ActionListener<>() {
            @Override
            public void onResponse(CoalescedRangeResult result) {
                resultRef.set(result);
                latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                latch.countDown();
            }
        });

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNotNull(resultRef.get());
        assertTrue(resultRef.get().ranges().isEmpty());
        resultRef.get().release().close();
    }

    public void testReadCoalescedFailure() throws Exception {
        StorageObject failingObject = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() throws IOException {
                throw new IOException("test failure");
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                throw new IOException("test failure");
            }

            @Override
            public long length() {
                return 1000;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://fail.parquet");
            }
        };

        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> failureRef = new AtomicReference<>();

        CoalescedRangeReader.readCoalesced(
            failingObject,
            List.of(new ByteRange(0, 100)),
            0,
            breaker,
            Runnable::run,
            new ActionListener<>() {
                @Override
                public void onResponse(CoalescedRangeResult result) {
                    result.release().close();
                    latch.countDown();
                }

                @Override
                public void onFailure(Exception e) {
                    failureRef.set(e);
                    latch.countDown();
                }
            }
        );

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNotNull(failureRef.get());
        assertThat(failureRef.get().getMessage(), containsString("test failure"));
    }

    /**
     * A coalesced buffer that only received a short read must throw before any constituent is
     * sliced, rather than hand out a truncated view. Here 100 bytes were requested but only 10
     * arrived.
     */
    public void testSliceConstituentsShortReadThrows() {
        ByteBuffer shortBuffer = ByteBuffer.allocate(100);
        shortBuffer.position(0).limit(10);
        MergedRange mr = new MergedRange(0, 100, List.of(new ByteRange(0, 10), new ByteRange(90, 10)));
        Map<ByteRange, ByteBuffer> results = new HashMap<>();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> CoalescedRangeReader.sliceConstituents(shortBuffer, mr, results)
        );
        assertThat(e.getMessage(), containsString("received [10] bytes but merged range requires [100]"));
        // The short-read check runs before the loop, so no constituent is inserted.
        assertEquals(0, results.size());
    }

    /**
     * Gate for the hang/leak fix: when a merged-range read is delivered as a short read, slicing a
     * far constituent throws inside {@code onResponse}. The reader must fail the listener and return
     * the coalesced buffer's native memory to the allocator. Before the fix, the throw escaped
     * {@code onResponse}, the terminal {@code complete()} was skipped, the listener hung forever, and
     * the coalesced buffer stayed charged against the allocator.
     */
    public void testShortReadFailsListenerAndReleasesMemory() throws Exception {
        long breakerBaseline = breaker.getUsed();

        // [0,10) and [90,10) are 80 bytes apart; maxCoalesceGap=1024 merges them into a single
        // 100-byte range with two constituents.
        List<ByteRange> ranges = List.of(new ByteRange(0, 10), new ByteRange(90, 10));

        StorageObject shortReadObject = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException("async path only");
            }

            @Override
            public long length() {
                return 100;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://short.parquet");
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                executor.execute(() -> {
                    final DirectReadBuffer drb;
                    try {
                        drb = factory.allocateWritableWindow((int) length);
                    } catch (IOException e) {
                        listener.onFailure(e);
                        return;
                    }
                    // Simulate a short read: only 10 of the requested bytes arrived.
                    drb.buffer().position(0).limit(10);
                    try {
                        listener.onResponse(drb);
                    } catch (Exception e) {
                        // Faithful to StorageObject#readBytesAsync: close the buffer and rethrow if the
                        // listener throws. With the fix, onResponse folds the slice failure internally
                        // and never throws, so this branch is not exercised.
                        drb.close();
                        throw e;
                    }
                });
            }
        };

        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<CoalescedRangeResult> resultRef = new AtomicReference<>();
        AtomicReference<Exception> failureRef = new AtomicReference<>();

        CoalescedRangeReader.readCoalesced(shortReadObject, ranges, 1024, breaker, Runnable::run, new ActionListener<>() {
            @Override
            public void onResponse(CoalescedRangeResult result) {
                resultRef.set(result);
                latch.countDown();
            }

            @Override
            public void onFailure(Exception e) {
                failureRef.set(e);
                latch.countDown();
            }
        });

        assertTrue("listener never completed - short read hung the coalesced read", latch.await(10, TimeUnit.SECONDS));
        if (resultRef.get() != null) {
            resultRef.get().release().close();
        }
        assertNotNull(failureRef.get());
        assertThat(failureRef.get(), instanceOf(IllegalArgumentException.class));
        assertThat(failureRef.get().getMessage(), containsString("Short read"));
        // The coalesced buffer was charged against the circuit breaker on allocate; the failure path
        // must uncharge it. Without the fix the throw skips complete(), the buffer stays charged, and
        // this assertion fails (the earlier hang is caught by the latch timeout above).
        assertEquals("coalesced buffer stayed charged to the breaker after the short-read failure", breakerBaseline, breaker.getUsed());
    }

    /**
     * Loop-pressure regression: across many iterations each merged range is randomly delivered as a
     * success, a short read (slice throws), or a backend failure (buffer already released). Whatever
     * the outcome, the allocator must return to its baseline once the coalesced result is released,
     * proving no path leaks a coalesced buffer. Uses a real thread pool so the completion race
     * between siblings is exercised; the pool is shut down in a finally so the test runner does not
     * flag a leaked thread.
     */
    public void testReadCoalescedReturnsToBaselineUnderInjectedFailures() throws Exception {
        long breakerBaseline = breaker.getUsed();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            int iterations = 256;
            for (int i = 0; i < iterations; i++) {
                // Two merged ranges: [0,10)+[90,10) (two constituents, short read can throw) and a far
                // [5000,10) (its own single-constituent merged range).
                List<ByteRange> ranges = List.of(new ByteRange(0, 10), new ByteRange(90, 10), new ByteRange(5000, 10));

                StorageObject injecting = new StorageObject() {
                    @Override
                    public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

                    @Override
                    public String version() {
                        return "v1";
                    }

                    @Override
                    public StorageIdentity storageIdentity() {
                        return AbstractTestStorageObject.NOOP;
                    }

                    @Override
                    public InputStream newStream(long position, long length) {
                        throw new UnsupportedOperationException("async path only");
                    }

                    @Override
                    public long length() {
                        return 6000;
                    }

                    @Override
                    public Instant lastModified() {
                        return Instant.now();
                    }

                    @Override
                    public boolean exists() {
                        return true;
                    }

                    @Override
                    public StoragePath path() {
                        return StoragePath.of("memory://inject.parquet");
                    }

                    @Override
                    public void readBytesAsync(
                        long position,
                        long length,
                        DirectBufferFactory factory,
                        Executor exec,
                        ActionListener<DirectReadBuffer> listener
                    ) {
                        // Choose the outcome on the calling (test) thread so the shared randomness
                        // source is never touched from a pool thread.
                        int mode = randomIntBetween(0, 2);
                        exec.execute(() -> {
                            if (mode == 0) {
                                // Backend failure: the buffer was never handed out (or already released),
                                // matching the onFailure contract.
                                listener.onFailure(new IOException("injected backend failure"));
                                return;
                            }
                            final DirectReadBuffer drb;
                            try {
                                drb = factory.allocateWritableWindow((int) length);
                            } catch (IOException e) {
                                listener.onFailure(e);
                                return;
                            }
                            // mode == 1: full read; mode == 2: short read (only 10 bytes).
                            int delivered = mode == 1 ? (int) length : 10;
                            drb.buffer().position(0).limit(delivered);
                            try {
                                listener.onResponse(drb);
                            } catch (Exception e) {
                                drb.close();
                                throw e;
                            }
                        });
                    }
                };

                CountDownLatch latch = new CountDownLatch(1);
                AtomicReference<CoalescedRangeResult> resultRef = new AtomicReference<>();
                AtomicReference<Exception> failureRef = new AtomicReference<>();

                CoalescedRangeReader.readCoalesced(injecting, ranges, 1024, breaker, executor, new ActionListener<>() {
                    @Override
                    public void onResponse(CoalescedRangeResult result) {
                        resultRef.set(result);
                        latch.countDown();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        failureRef.set(e);
                        latch.countDown();
                    }
                });

                assertTrue("iteration " + i + " never completed", latch.await(10, TimeUnit.SECONDS));
                CoalescedRangeResult result = resultRef.get();
                if (result != null) {
                    result.release().close();
                }
                assertEquals("iteration " + i + " leaked breaker-charged memory", breakerBaseline, breaker.getUsed());
            }
        } finally {
            executor.shutdown();
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    public void testFooterCacheHitSkipsAsyncGetAndCopiesBytes() throws Exception {
        byte[] data = sequentialBytes(4096);
        CountingStorage counting = new CountingStorage(data);
        FooterByteCache cache = footerCache();
        cache.put(FooterByteCache.Key.keyFor(counting), data);

        List<ByteRange> ranges = List.of(new ByteRange(0, 100), new ByteRange(200, 50));
        CoalescedRangeResult result = awaitCoalesced(counting, ranges, cache);
        try {
            assertEquals(0, counting.asyncGets.get());
            assertRangeEquals(data, result.ranges().get(new ByteRange(0, 100)), 0, 100);
            assertRangeEquals(data, result.ranges().get(new ByteRange(200, 50)), 200, 50);
        } finally {
            result.release().close();
        }
    }

    public void testFooterCacheHitSyncSkipsReadBytes() throws Exception {
        byte[] data = sequentialBytes(2048);
        CountingStorage counting = new CountingStorage(data);
        FooterByteCache cache = footerCache();
        cache.put(FooterByteCache.Key.keyFor(counting), data);

        CoalescedRangeResult result = CoalescedRangeReader.readCoalescedSync(
            counting,
            List.of(new ByteRange(10, 20)),
            0,
            breaker,
            null,
            cache
        );
        try {
            assertEquals(0, counting.syncGets.get());
            assertRangeEquals(data, result.ranges().get(new ByteRange(10, 20)), 10, 20);
        } finally {
            result.release().close();
        }
    }

    public void testFooterCacheSuffixMissStillGets() throws Exception {
        byte[] data = sequentialBytes(100 * 1024);
        CountingStorage counting = new CountingStorage(data);
        FooterByteCache cache = footerCache();
        int tail = 64 * 1024;
        cache.put(FooterByteCache.Key.keyFor(counting), java.util.Arrays.copyOfRange(data, data.length - tail, data.length));

        CoalescedRangeResult miss = awaitCoalesced(counting, List.of(new ByteRange(0, 100)), cache);
        try {
            assertEquals(1, counting.asyncGets.get());
            assertRangeEquals(data, miss.ranges().get(new ByteRange(0, 100)), 0, 100);
        } finally {
            miss.release().close();
        }

        counting.asyncGets.set(0);
        CoalescedRangeResult hit = awaitCoalesced(counting, List.of(new ByteRange(data.length - 50, 50)), cache);
        try {
            assertEquals(0, counting.asyncGets.get());
            assertRangeEquals(data, hit.ranges().get(new ByteRange(data.length - 50, 50)), data.length - 50, 50);
        } finally {
            hit.release().close();
        }
    }

    public void testFooterCacheEvictionForcesGet() throws Exception {
        byte[] data = sequentialBytes(256);
        CountingStorage counting = new CountingStorage(data);
        FooterByteCache cache = FooterByteCache.fromSettings(Settings.builder().put("esql.external.cache.footer.size", "1kb").build());
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(counting);
        cache.put(key, data);
        assertNotNull(cache.get(key));
        for (int i = 0; i < 16; i++) {
            cache.put(
                new FooterByteCache.Key(AbstractTestStorageObject.NOOP, "memory://other-" + i + ".parquet", 256, "v1"),
                sequentialBytes(256)
            );
        }
        assertNull(cache.get(key));

        CoalescedRangeResult result = awaitCoalesced(counting, List.of(new ByteRange(0, 32)), cache);
        try {
            assertEquals(1, counting.asyncGets.get());
            assertRangeEquals(data, result.ranges().get(new ByteRange(0, 32)), 0, 32);
        } finally {
            result.release().close();
        }
    }

    public void testFooterCacheHitDoesNotChargeWatermark() throws Exception {
        byte[] data = sequentialBytes(512);
        CountingStorage counting = new CountingStorage(data);
        FooterByteCache cache = footerCache();
        cache.put(FooterByteCache.Key.keyFor(counting), data);
        ParquetIoWatermark watermark = new ParquetIoWatermark(1_000_000);

        CoalescedRangeResult result = awaitCoalesced(counting, List.of(new ByteRange(0, 64)), cache, watermark);
        try {
            assertEquals(0, counting.asyncGets.get());
            assertEquals(0L, watermark.used());
            assertTrue(breaker.getUsed() > 0);
        } finally {
            result.release().close();
        }
        assertEquals(0L, breaker.getUsed());
    }

    public void testFooterCacheHitCopyDoesNotAliasLruArray() throws Exception {
        byte[] data = sequentialBytes(128);
        CountingStorage counting = new CountingStorage(data);
        FooterByteCache cache = footerCache();
        byte[] cached = data.clone();
        cache.put(FooterByteCache.Key.keyFor(counting), cached);

        CoalescedRangeResult result = awaitCoalesced(counting, List.of(new ByteRange(0, 8)), cache);
        try {
            cached[0] = (byte) 0x7F;
            ByteBuffer delivered = result.ranges().get(new ByteRange(0, 8));
            assertEquals(data[0], delivered.get(delivered.position()));
        } finally {
            result.release().close();
        }
    }

    public void testFooterCacheHitCompletesOnExecutorNotInline() throws Exception {
        byte[] data = sequentialBytes(64);
        CountingStorage counting = new CountingStorage(data);
        FooterByteCache cache = footerCache();
        cache.put(FooterByteCache.Key.keyFor(counting), data);

        List<Runnable> queued = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<CoalescedRangeResult> resultRef = new AtomicReference<>();
        AtomicReference<Exception> failureRef = new AtomicReference<>();
        CoalescedRangeReader.readCoalesced(
            counting,
            List.of(new ByteRange(0, 16)),
            0,
            breaker,
            null,
            null,
            cache,
            queued::add,
            new ActionListener<>() {
                @Override
                public void onResponse(CoalescedRangeResult result) {
                    resultRef.set(result);
                    latch.countDown();
                }

                @Override
                public void onFailure(Exception e) {
                    failureRef.set(e);
                    latch.countDown();
                }
            }
        );
        assertNull(resultRef.get());
        assertEquals(1, queued.size());
        queued.getFirst().run();
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNull(failureRef.get());
        try {
            assertEquals(0, counting.asyncGets.get());
            assertEquals(16, resultRef.get().ranges().get(new ByteRange(0, 16)).remaining());
        } finally {
            resultRef.get().release().close();
        }
    }

    public void testFooterCacheHitUsesFileAbsoluteOffsetForRangeView() throws Exception {
        byte[] file = sequentialBytes(1000);
        int viewStart = 900;
        CountingStorage counting = new CountingStorage(file) {
            @Override
            public long length() {
                return 100;
            }

            @Override
            public long lengthForFooterCacheKey() {
                return file.length;
            }

            @Override
            public long offsetForFooterCache(long position) {
                return viewStart + position;
            }
        };
        FooterByteCache cache = footerCache();
        cache.put(FooterByteCache.Key.keyFor(counting), java.util.Arrays.copyOfRange(file, viewStart, file.length));

        CoalescedRangeResult result = awaitCoalesced(counting, List.of(new ByteRange(0, 40)), cache);
        try {
            assertEquals(0, counting.asyncGets.get());
            assertRangeEquals(file, result.ranges().get(new ByteRange(0, 40)), viewStart, 40);
        } finally {
            result.release().close();
        }
    }

    public void testUnissuedCountsGetMissesOnly() throws Exception {
        byte[] data = sequentialBytes(100 * 1024);
        CountingStorage counting = new CountingStorage(data);
        FooterByteCache cache = footerCache();
        int tail = 64 * 1024;
        cache.put(FooterByteCache.Key.keyFor(counting), java.util.Arrays.copyOfRange(data, data.length - tail, data.length));

        RowGroupIo lease = new RowGroupIo();
        CoalescedRangeResult result;
        try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(lease, true)) {
            result = awaitCoalesced(counting, List.of(new ByteRange(0, 100), new ByteRange(data.length - 50, 50)), cache);
        }
        try {
            assertEquals("only footer-cache misses are unissued GETs", 1, lease.outstanding());
            assertEquals(1, counting.asyncGets.get());
        } finally {
            result.release().close();
        }
    }

    public void testScopeVisibleOnCallingThreadDuringStart() throws Exception {
        byte[] data = sequentialBytes(64);
        RowGroupIo lease = new RowGroupIo();
        AtomicReference<RowGroupIo> seenLease = new AtomicReference<>();
        AtomicBoolean seenCountGets = new AtomicBoolean();
        CountingStorage counting = new CountingStorage(data) {
            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                StorageIoAffinity.Scope scope = StorageIoAffinity.current();
                seenLease.set(scope == null ? null : scope.lease());
                seenCountGets.set(scope != null && scope.countGets);
                return super.startReadBytesAsync(position, length, factory, executor, listener);
            }
        };
        CoalescedRangeResult result;
        try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(lease, true)) {
            result = awaitCoalesced(counting, List.of(new ByteRange(0, 16)), null);
        }
        try {
            assertSame(lease, seenLease.get());
            assertTrue(seenCountGets.get());
        } finally {
            result.release().close();
        }
    }

    public void testNestedScopeRestoresOuter() throws Exception {
        byte[] data = sequentialBytes(64);
        RowGroupIo outerLease = new RowGroupIo();
        RowGroupIo innerLease = new RowGroupIo();
        AtomicReference<RowGroupIo> seenDuringStart = new AtomicReference<>();
        CountingStorage counting = new CountingStorage(data) {
            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                StorageIoAffinity.Scope scope = StorageIoAffinity.current();
                seenDuringStart.set(scope == null ? null : scope.lease());
                return super.startReadBytesAsync(position, length, factory, executor, listener);
            }
        };
        CoalescedRangeResult result;
        try (StorageIoAffinity.Scope outer = StorageIoAffinity.open(outerLease, true)) {
            try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(innerLease, false)) {
                result = awaitCoalesced(counting, List.of(new ByteRange(0, 8)), null);
            }
            assertSame(outer, StorageIoAffinity.current());
            assertSame(outerLease, StorageIoAffinity.current().lease());
            assertTrue(StorageIoAffinity.current().countGets);
        }
        assertNull(StorageIoAffinity.current());
        try {
            assertSame(innerLease, seenDuringStart.get());
        } finally {
            result.release().close();
        }
    }

    public void testPerGetAdmitIsNotDoubleCounted() throws Exception {
        byte[] data = sequentialBytes(64);
        ParquetIoWatermark watermark = new ParquetIoWatermark(1024);
        RowGroupIo lease = new RowGroupIo();
        CoalescedRangeResult result;
        try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(lease, true)) {
            result = awaitCoalesced(
                new CountingStorage(data),
                List.of(new ByteRange(0, 64)),
                null,
                watermark,
                ParquetIoWatermark.ByteGate.PER_GET
            );
        }
        try {
            assertEquals("unit ticket plus alloc must swap, not stack, the charge", HeapFootprint.byteArrayBytes(64), watermark.used());
        } finally {
            result.release().close();
        }
        assertEquals(0, watermark.used());
    }

    public void testPerGetWaitsBeforeStartReadBytesAsync() throws Exception {
        byte[] data = sequentialBytes(32);
        ParquetIoWatermark watermark = new ParquetIoWatermark(50);
        RowGroupIo owner = new RowGroupIo();
        ParquetIoWatermark.AdmitHold blocker = occupyOvershoot(watermark, 80, owner);
        AtomicInteger starts = new AtomicInteger();
        CountingStorage storage = new CountingStorage(data) {
            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                starts.incrementAndGet();
                return super.startReadBytesAsync(position, length, factory, executor, listener);
            }
        };
        RowGroupIo waiter = new RowGroupIo();
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<CoalescedRangeResult> resultRef = new AtomicReference<>();
        AtomicReference<Exception> error = new AtomicReference<>();
        try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(waiter, true)) {
            CoalescedRangeReader.readCoalesced(
                storage,
                List.of(new ByteRange(0, 16)),
                0,
                breaker,
                watermark,
                null,
                null,
                ParquetIoWatermark.ByteGate.PER_GET,
                Runnable::run,
                new ActionListener<>() {
                    @Override
                    public void onResponse(CoalescedRangeResult result) {
                        resultRef.set(result);
                        done.countDown();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        error.set(e);
                        done.countDown();
                    }
                }
            );
        }
        assertBusy(() -> assertEquals(1, watermark.waiterCount()));
        assertEquals("startReadBytesAsync must not run until the unit ticket grants", 0, starts.get());
        blocker.drop();
        watermark.clearOwner(owner);
        assertTrue(done.await(5, TimeUnit.SECONDS));
        assertNull(error.get());
        assertEquals(1, starts.get());
        resultRef.get().release().close();
    }

    public void testPerGetCancelBeforeGrantCompletesBatch() throws Exception {
        byte[] data = sequentialBytes(64);
        ParquetIoWatermark watermark = new ParquetIoWatermark(50);
        RowGroupIo owner = new RowGroupIo();
        ParquetIoWatermark.AdmitHold blocker = occupyOvershoot(watermark, 80, owner);
        AtomicInteger starts = new AtomicInteger();
        CountingStorage storage = new CountingStorage(data) {
            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                starts.incrementAndGet();
                return super.startReadBytesAsync(position, length, factory, executor, listener);
            }
        };
        CountDownLatch listenerDone = new CountDownLatch(1);
        AtomicReference<Exception> error = new AtomicReference<>();
        AtomicReference<CoalescedRangeResult> success = new AtomicReference<>();
        RowGroupIo waiter = new RowGroupIo();
        Releasable cancel;
        try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(waiter, false)) {
            cancel = CoalescedRangeReader.readCoalesced(
                storage,
                List.of(new ByteRange(0, 8), new ByteRange(40, 8)),
                0,
                breaker,
                watermark,
                null,
                null,
                ParquetIoWatermark.ByteGate.PER_GET,
                Runnable::run,
                new ActionListener<>() {
                    @Override
                    public void onResponse(CoalescedRangeResult result) {
                        success.set(result);
                        listenerDone.countDown();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        error.set(e);
                        listenerDone.countDown();
                    }
                }
            );
        }
        assertBusy(() -> assertEquals(1, watermark.waiterCount()));
        cancel.close();
        assertTrue(listenerDone.await(5, TimeUnit.SECONDS));
        assertThat(error.get(), instanceOf(EsRejectedExecutionException.class));
        assertNull(success.get());
        assertEquals(0, starts.get());
        assertEquals(0, waiter.outstanding());
        assertEquals(0L, breaker.getUsed());
        assertEquals(80, watermark.used());
        blocker.drop();
        watermark.clearOwner(owner);
        assertEquals(0, watermark.used());
        assertEquals(0, watermark.waiterCount());
    }

    public void testUngatedNullHoldStillForceAdds() throws Exception {
        byte[] data = sequentialBytes(32);
        ParquetIoWatermark watermark = new ParquetIoWatermark(50);
        watermark.forceAdd(80);
        CoalescedRangeResult result = awaitCoalesced(
            new CountingStorage(data),
            List.of(new ByteRange(0, 16)),
            null,
            watermark,
            ParquetIoWatermark.ByteGate.UNGATED
        );
        try {
            assertEquals(80 + HeapFootprint.byteArrayBytes(16), watermark.used());
        } finally {
            result.release().close();
        }
        assertEquals(80, watermark.used());
        watermark.release(80);
    }

    /**
     * Sync: one unit ticket for three GETs. Cap fits two ranges; the third does not create a
     * partial holder. Charge-on-expiry is gone. This path waits on {@code actionGet};
     * {@link #testAsyncPerGetUnitTicketNoPartialHolders} is the async proof.
     */
    public void testPerGetUnitTicketNoPartialHolders() throws Exception {
        byte[] data = sequentialBytes(64);
        ParquetIoWatermark watermark = new ParquetIoWatermark(20);
        RowGroupIo owner = new RowGroupIo();
        ParquetIoWatermark.AdmitHold blocker = occupyOvershoot(watermark, 25, owner);
        CountingStorage storage = new CountingStorage(data);
        List<ByteRange> ranges = List.of(new ByteRange(0, 10), new ByteRange(20, 10), new ByteRange(40, 10));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<CoalescedRangeResult> resultRef = new AtomicReference<>();
        AtomicReference<Exception> error = new AtomicReference<>();
        Thread thread = new Thread(() -> {
            started.countDown();
            try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(new RowGroupIo(), false)) {
                resultRef.set(
                    CoalescedRangeReader.readCoalescedSync(
                        storage,
                        ranges,
                        0,
                        breaker,
                        watermark,
                        null,
                        ParquetIoWatermark.ByteGate.PER_GET
                    )
                );
            } catch (Exception e) {
                error.set(e);
            } finally {
                done.countDown();
            }
        });
        thread.start();
        assertTrue(started.await(5, TimeUnit.SECONDS));
        assertFalse("sync unit ticket must wait, not force-charge", done.await(50, TimeUnit.MILLISECONDS));
        assertEquals(0, storage.syncGets.get());
        blocker.drop();
        watermark.clearOwner(owner);
        assertTrue(done.await(5, TimeUnit.SECONDS));
        thread.join();
        assertNull(error.get());
        try {
            assertEquals(3, storage.syncGets.get());
            assertEquals(3 * HeapFootprint.byteArrayBytes(10), watermark.used());
        } finally {
            if (resultRef.get() != null) {
                resultRef.get().release().close();
            }
        }
        assertEquals(0, watermark.used());
    }

    public void testTicketGrantStillTripsRequestBreaker() throws Exception {
        byte[] data = sequentialBytes(64);
        CircuitBreaker smallBreaker = new LimitedBreaker("small", ByteSizeValue.ofBytes(32));
        ParquetIoWatermark watermark = new ParquetIoWatermark(1024);
        CircuitBreakingException e;
        try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(new RowGroupIo(), false)) {
            e = expectThrows(
                CircuitBreakingException.class,
                () -> CoalescedRangeReader.readCoalescedSync(
                    new CountingStorage(data),
                    List.of(new ByteRange(0, 64)),
                    0,
                    smallBreaker,
                    watermark,
                    null,
                    ParquetIoWatermark.ByteGate.PER_GET
                )
            );
        }
        assertThat(e.getMessage(), containsString("over test limit"));
        assertEquals(0L, smallBreaker.getUsed());
        assertEquals(0, watermark.used());
    }

    /**
     * Async: same three-range unit as {@link #testPerGetUnitTicketNoPartialHolders}, without
     * parking the caller. This is the async-ticket proof, not the sync {@code actionGet} path.
     */
    public void testAsyncPerGetUnitTicketNoPartialHolders() throws Exception {
        byte[] data = sequentialBytes(64);
        ParquetIoWatermark watermark = new ParquetIoWatermark(20);
        RowGroupIo owner = new RowGroupIo();
        ParquetIoWatermark.AdmitHold blocker = occupyOvershoot(watermark, 25, owner);
        AtomicInteger starts = new AtomicInteger();
        CountingStorage storage = new CountingStorage(data) {
            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                starts.incrementAndGet();
                StorageRetryCancellation.isCancelled();
                return super.startReadBytesAsync(position, length, factory, executor, listener);
            }
        };
        CountDownLatch listenerDone = new CountDownLatch(1);
        AtomicReference<Exception> error = new AtomicReference<>();
        AtomicReference<CoalescedRangeResult> success = new AtomicReference<>();
        try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(new RowGroupIo(), false)) {
            CoalescedRangeReader.readCoalesced(
                storage,
                List.of(new ByteRange(0, 10), new ByteRange(20, 10), new ByteRange(40, 10)),
                0,
                breaker,
                watermark,
                null,
                null,
                ParquetIoWatermark.ByteGate.PER_GET,
                Runnable::run,
                new ActionListener<>() {
                    @Override
                    public void onResponse(CoalescedRangeResult result) {
                        success.set(result);
                        listenerDone.countDown();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        error.set(e);
                        listenerDone.countDown();
                    }
                }
            );
        }
        assertBusy(() -> assertEquals(1, watermark.waiterCount()));
        assertEquals(0, starts.get());
        blocker.drop();
        watermark.clearOwner(owner);
        assertTrue(listenerDone.await(5, TimeUnit.SECONDS));
        try {
            assertNull(error.get());
            assertNotNull(success.get());
            assertEquals(3, starts.get());
            assertEquals(3 * HeapFootprint.byteArrayBytes(10), watermark.used());
        } finally {
            if (success.get() != null) {
                success.get().release().close();
            }
        }
        assertEquals(0, watermark.used());
    }

    private static FooterByteCache footerCache() {
        return FooterByteCache.fromSettings(Settings.EMPTY);
    }

    private static byte[] sequentialBytes(int length) {
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++) {
            data[i] = (byte) (i & 0xFF);
        }
        return data;
    }

    private static void assertRangeEquals(byte[] data, ByteBuffer buf, int offset, int length) {
        assertNotNull(buf);
        assertEquals(length, buf.remaining());
        for (int i = 0; i < length; i++) {
            assertEquals(data[offset + i], buf.get(buf.position() + i));
        }
    }

    private CoalescedRangeResult awaitCoalesced(StorageObject storageObject, List<ByteRange> ranges, FooterByteCache cache)
        throws Exception {
        return awaitCoalesced(storageObject, ranges, cache, null);
    }

    private CoalescedRangeResult awaitCoalesced(
        StorageObject storageObject,
        List<ByteRange> ranges,
        FooterByteCache cache,
        ParquetIoWatermark watermark
    ) throws Exception {
        return awaitCoalesced(storageObject, ranges, cache, watermark, ParquetIoWatermark.ByteGate.UNGATED);
    }

    private CoalescedRangeResult awaitCoalesced(
        StorageObject storageObject,
        List<ByteRange> ranges,
        FooterByteCache cache,
        ParquetIoWatermark watermark,
        ParquetIoWatermark.ByteGate byteGate
    ) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<CoalescedRangeResult> resultRef = new AtomicReference<>();
        AtomicReference<Exception> failureRef = new AtomicReference<>();
        CoalescedRangeReader.readCoalesced(
            storageObject,
            ranges,
            0,
            breaker,
            watermark,
            null,
            cache,
            byteGate,
            Runnable::run,
            new ActionListener<>() {
                @Override
                public void onResponse(CoalescedRangeResult result) {
                    resultRef.set(result);
                    latch.countDown();
                }

                @Override
                public void onFailure(Exception e) {
                    failureRef.set(e);
                    latch.countDown();
                }
            }
        );
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNull(failureRef.get());
        assertNotNull(resultRef.get());
        return resultRef.get();
    }

    private static class CountingStorage implements StorageObject {
        @Override
        public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

        @Override
        public String version() {
            return "v1";
        }

        @Override
        public StorageIdentity storageIdentity() {
            return AbstractTestStorageObject.NOOP;
        }

        private final byte[] data;
        final AtomicInteger asyncGets = new AtomicInteger();
        final AtomicInteger syncGets = new AtomicInteger();

        CountingStorage(byte[] data) {
            this.data = data;
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(data);
        }

        @Override
        public InputStream newStream(long position, long length) {
            return new ByteArrayInputStream(data, (int) position, (int) length);
        }

        @Override
        public int readBytes(long position, ByteBuffer target) {
            syncGets.incrementAndGet();
            int toCopy = Math.min(target.remaining(), data.length - (int) position);
            if (toCopy <= 0) {
                return -1;
            }
            target.put(data, (int) position, toCopy);
            return toCopy;
        }

        @Override
        public void readBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener
        ) {
            asyncGets.incrementAndGet();
            StorageObject.super.readBytesAsync(position, length, factory, executor, listener);
        }

        @Override
        public Releasable startReadBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener
        ) {
            return StorageObject.super.startReadBytesAsync(position, length, factory, executor, listener);
        }

        @Override
        public long length() {
            return data.length;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of("memory://footer-cache.parquet");
        }
    }

    public void testDiskBackedFooterCacheSkipsWholeFooterReadForNonFooterRange() throws Exception {
        byte[] data = randomByteArrayOfLength(4096);
        CountingStorage storage = new CountingStorage(data);
        Path dir = createTempDir("coalesced-disk-footer");
        try (DiskSlabByteCache diskCache = new DiskSlabByteCache(dir, 64L * 1024L)) {
            FooterByteCache footerCache = FooterByteCache.fromSettings(Settings.EMPTY, diskCache);
            FooterByteCache.Key key = FooterByteCache.Key.keyFor(storage);
            assertNotNull(key);
            byte[] tail = new byte[512];
            System.arraycopy(data, data.length - 512, tail, 0, 512);
            footerCache.put(key, tail);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (diskCache.writes() < 1 && System.nanoTime() < deadline) {
                Thread.sleep(5L);
            }
            assertEquals(1L, diskCache.writes());

            assertFalse(CoalescedRangeReader.isCoveredByFooterCache(storage, 0L, 512, footerCache));
            assertFalse(CoalescedRangeReader.isCoveredByFooterCache(storage, data.length - 512L, 512, footerCache));
            assertEquals(0L, diskCache.hits());
            assertEquals(0L, diskCache.misses());

            ByteRange nonFooter = new ByteRange(0L, 512);
            CoalescedRangeResult res = awaitCoalesced(storage, List.of(nonFooter), footerCache);
            try {
                assertRangeEquals(data, res.ranges().get(nonFooter), 0, 512);
            } finally {
                res.release().close();
            }
            assertEquals(0L, diskCache.hits());
            assertEquals(0L, diskCache.misses());
            assertEquals(1, storage.asyncGets.get());
        }
    }

    private static ParquetIoWatermark.AdmitHold occupyOvershoot(ParquetIoWatermark watermark, long bytes, RowGroupIo lease)
        throws Exception {
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<ParquetIoWatermark.AdmitHold> hold = new AtomicReference<>();
        AtomicReference<Exception> error = new AtomicReference<>();
        watermark.admitAsync(bytes, lease, () -> false, Runnable::run).addListener(ActionListener.wrap(granted -> {
            hold.set(granted);
            done.countDown();
        }, e -> {
            error.set(e);
            done.countDown();
        }));
        assertTrue(done.await(5, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw error.get();
        }
        assertNotNull(hold.get());
        assertEquals(bytes, watermark.used());
        return hold.get();
    }
}
