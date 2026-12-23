/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitive;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.compute.operator.topn.TopNEncoder;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThresholdAware;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class AsyncExternalSourceOperatorFactoryThresholdTests extends ESTestCase {

    private static final BlockFactory BLOCK_FACTORY = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();
    private static final StoragePath PATH = StoragePath.of("s3://bucket/data.parquet");
    private static final List<Attribute> ATTRIBUTES = List.of(
        new FieldAttribute(Source.EMPTY, "value", new EsField("value", DataType.LONG, Map.of(), false, EsField.TimeSeriesFieldType.NONE))
    );
    private static final List<Attribute> KEYWORD_ATTRIBUTES = List.of(
        new FieldAttribute(Source.EMPTY, "name", new EsField("name", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE))
    );

    public void testCachedThresholdIsSharedAcrossConcurrentNativeReads() {
        ManualAsyncReader reader = new ManualAsyncReader();
        AsyncExternalSourceOperatorFactory factory = baseFactory(reader).build();
        installThreshold(factory, false);

        SourceOperator first = factory.get(driverContext());
        SourceOperator second = factory.get(driverContext());

        assertThat(reader.thresholds.get(1), sameInstance(reader.thresholds.get(0)));

        reader.completeAll();
        first.close();
        second.close();
    }

    public void testSetNumericThresholdSupplierAfterOperatorCreationThrows() {
        ManualAsyncReader reader = new ManualAsyncReader();
        AsyncExternalSourceOperatorFactory factory = baseFactory(reader).build();

        SourceOperator operator = factory.get(driverContext());
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> installThreshold(factory, false));

        assertThat(e.getMessage(), containsString("numeric threshold must be installed before source operators are created"));
        reader.completeAll();
        operator.close();
    }

    /**
     * A {@code noFurtherCandidates()} probe that lands after the last operator hold was released must not rebuild
     * the threshold: doing so acquires a fresh TopN side channel whose request-breaker bytes nothing releases, which
     * is how a 64-byte {@code request} leak surfaced once per csv-spec task. The supplier counts {@code build()} calls
     * and the channel holds an offered bound on a tracked breaker so both acquisition and release are observed directly.
     */
    public void testProbeAfterLastReleaseDoesNotAcquireSideChannel() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        CountingReader reader = new CountingReader(false);
        AsyncExternalSourceOperatorFactory factory = AsyncExternalSourceOperatorFactory.builder(
            new TestStorageProvider(),
            reader,
            PATH,
            KEYWORD_ATTRIBUTES,
            100,
            10,
            Runnable::run
        ).build();
        SharedMinCompetitive.KeyConfig keyConfig = new SharedMinCompetitive.KeyConfig(ElementType.BYTES_REF, TopNEncoder.UTF8, true, false);
        AtomicInteger buildCount = new AtomicInteger();
        SharedMinCompetitive.Supplier supplier = new SharedMinCompetitive.Supplier(breaker, List.of(keyConfig)) {
            @Override
            protected SharedMinCompetitive build() {
                buildCount.incrementAndGet();
                return super.build();
            }
        };
        factory.setMinCompetitiveSupplier(supplier, "name", ElementType.BYTES_REF, true, false);

        // The read path builds the threshold, which takes the only reference on the side channel.
        SourceOperator operator = factory.get(driverContext());
        assertEquals(1, reader.reads.get());
        assertEquals(1, buildCount.get());
        // SharedMinCompetitive charges lazily on offer; publish a bound so breaker accounting is also exercised.
        try (SharedMinCompetitive held = supplier.get()) {
            assertTrue(held.offer(new BytesRef(new byte[] { 1, 2, 3, 4 })));
        }
        assertThat(breaker.getUsed(), greaterThan(0L));

        // Closing the operator drops the last hold: the threshold is closed and the channel bytes come back.
        operator.close();
        assertThat(breaker.getUsed(), equalTo(0L));

        // A probe arriving after that must not rebuild the channel or charge anything again, and with no consumer
        // left it must tell the caller to stop rather than fall through to the (absent) limiter and report "keep going".
        assertTrue(factory.noFurtherCandidates());
        assertEquals(1, buildCount.get());
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A {@code noFurtherCandidates()} probe that runs before the first
     * {@link AsyncExternalSourceOperatorFactory#get} call (for instance from a listing prefetch
     * kicked during planning) must not build the threshold early, and must not treat
     * {@code operatorRefCount == 0} as post-close cancellation.
     */
    public void testProbeBeforeFirstOperatorDoesNotCancelOrAcquireSideChannel() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        CountingReader reader = new CountingReader(false);
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "parquet", "s3://bucket/*.parquet"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        ListingContinuation continuation = new ListingContinuation(seed, new ListingResume("tok-2", 0, 0));
        FileSplit split = new FileSplit("test", PATH, 0, 100, "parquet", Map.of(), Map.of());
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(split), continuation, 1, 0);
        AtomicReference<BooleanSupplier> prefetchCancelled = new AtomicReference<>();
        queue.setPrefetch((cont, abortBeforeList, listener) -> prefetchCancelled.set(abortBeforeList));

        AsyncExternalSourceOperatorFactory factory = AsyncExternalSourceOperatorFactory.builder(
            new TestStorageProvider(),
            reader,
            PATH,
            KEYWORD_ATTRIBUTES,
            100,
            10,
            Runnable::run
        ).sliceQueue(queue).build();
        SharedMinCompetitive.KeyConfig keyConfig = new SharedMinCompetitive.KeyConfig(ElementType.BYTES_REF, TopNEncoder.UTF8, true, false);
        AtomicInteger buildCount = new AtomicInteger();
        SharedMinCompetitive.Supplier supplier = new SharedMinCompetitive.Supplier(breaker, List.of(keyConfig)) {
            @Override
            protected SharedMinCompetitive build() {
                buildCount.incrementAndGet();
                return super.build();
            }
        };
        factory.setMinCompetitiveSupplier(supplier, "name", ElementType.BYTES_REF, true, false);
        factory.reorderSplitsForThreshold();

        assertFalse(factory.noFurtherCandidates());
        assertEquals(0, buildCount.get());
        assertThat(breaker.getUsed(), equalTo(0L));
        queue.kickPrefetch();
        assertNotNull(prefetchCancelled.get());
        assertFalse("pre-operator prefetch must not be cancelled as closed", prefetchCancelled.get().getAsBoolean());
        assertEquals(0, buildCount.get());
        assertThat(breaker.getUsed(), equalTo(0L));

        SourceOperator first = factory.get(driverContext());
        SourceOperator second = factory.get(driverContext());
        assertFalse(factory.noFurtherCandidates());
        assertEquals(1, buildCount.get());
        // SharedMinCompetitive charges lazily on offer; publish a bound so breaker accounting is also exercised.
        try (SharedMinCompetitive held = supplier.get()) {
            assertTrue(held.offer(new BytesRef(new byte[] { 1, 2, 3, 4 })));
        }
        assertThat(breaker.getUsed(), greaterThan(0L));

        first.close();
        assertFalse(factory.noFurtherCandidates());
        assertThat(breaker.getUsed(), greaterThan(0L));

        second.close();
        assertTrue(factory.noFurtherCandidates());
        assertEquals(1, buildCount.get());
        assertThat(breaker.getUsed(), equalTo(0L));
        assertEquals(AsyncExternalSourceOperatorFactory.OPERATOR_CLOSED, factory.operatorStateForTest());
        expectThrows(IllegalStateException.class, () -> factory.get(driverContext()));

        // Over-release transition clamps at OPERATOR_CLOSED rather than decrementing below it.
        assertEquals(AsyncExternalSourceOperatorFactory.OPERATOR_CLOSED, AsyncExternalSourceOperatorFactory.releaseStateTransition(1));
        assertEquals(AsyncExternalSourceOperatorFactory.OPERATOR_CLOSED, AsyncExternalSourceOperatorFactory.releaseStateTransition(0));
        assertEquals(
            AsyncExternalSourceOperatorFactory.OPERATOR_CLOSED,
            AsyncExternalSourceOperatorFactory.releaseStateTransition(AsyncExternalSourceOperatorFactory.OPERATOR_CLOSED)
        );
        assertEquals(
            AsyncExternalSourceOperatorFactory.OPERATOR_CLOSED,
            AsyncExternalSourceOperatorFactory.releaseStateTransition(AsyncExternalSourceOperatorFactory.OPERATOR_CLOSED - 1)
        );
        expectThrows(AssertionError.class, factory::releaseOperator);
        assertEquals(AsyncExternalSourceOperatorFactory.OPERATOR_CLOSED, factory.operatorStateForTest());
        assertTrue(factory.noFurtherCandidates());
        expectThrows(IllegalStateException.class, () -> factory.get(driverContext()));
    }

    public void testNoFurtherCandidatesShortCircuitsSyncWrapperRead() {
        CountingReader reader = new CountingReader(false);
        AsyncExternalSourceOperatorFactory factory = baseFactory(reader).build();
        SharedNumericThreshold threshold = installExhaustedThreshold(factory);

        SourceOperator operator = factory.get(driverContext());

        assertEquals(0, reader.reads.get());
        assertTrue(operator.isFinished());
        operator.close();
        threshold.close();
    }

    public void testNoFurtherCandidatesShortCircuitsNativeAsyncRead() {
        ManualAsyncReader reader = new ManualAsyncReader();
        AsyncExternalSourceOperatorFactory factory = baseFactory(reader).build();
        SharedNumericThreshold threshold = installExhaustedThreshold(factory);

        SourceOperator operator = factory.get(driverContext());

        assertEquals(0, reader.asyncReads.get());
        assertTrue(operator.isFinished());
        operator.close();
        threshold.close();
    }

    public void testNoFurtherCandidatesShortCircuitsMultiFileProducer() {
        CountingReader reader = new CountingReader(false);
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/data/f1.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/data/f2.parquet"), 100, Instant.EPOCH)
        );
        AsyncExternalSourceOperatorFactory factory = baseFactory(reader).fileList(
            GlobExpander.fileListOf(entries, "s3://bucket/data/*.parquet")
        ).build();
        SharedNumericThreshold threshold = installExhaustedThreshold(factory);

        SourceOperator operator = factory.get(driverContext());

        assertEquals(0, reader.reads.get());
        assertTrue(operator.isFinished());
        operator.close();
        threshold.close();
    }

    public void testNoFurtherCandidatesShortCircuitsSliceQueueProducer() {
        CountingReader reader = new CountingReader(false);
        FileSplit split = new FileSplit("test", PATH, 0, 100, "parquet", Map.of(FileSplitProvider.LAST_SPLIT_KEY, "true"), Map.of());
        AsyncExternalSourceOperatorFactory factory = baseFactory(reader).sliceQueue(new ExternalSliceQueue(List.of(split))).build();
        SharedNumericThreshold threshold = installExhaustedThreshold(factory);

        SourceOperator operator = factory.get(driverContext());

        assertEquals(0, reader.reads.get());
        assertTrue(operator.isFinished());
        operator.close();
        threshold.close();
    }

    public void testMultiKeyNumericMinCompetitiveWiringAndCloseLifecycle() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        ManualAsyncReader reader = new ManualAsyncReader();
        AsyncExternalSourceOperatorFactory factory = baseFactory(reader).build();
        SharedMinCompetitive.KeyConfig key0 = new SharedMinCompetitive.KeyConfig(
            ElementType.LONG,
            TopNEncoder.DEFAULT_SORTABLE,
            false,
            false
        );
        SharedMinCompetitive.KeyConfig key1 = new SharedMinCompetitive.KeyConfig(ElementType.BYTES_REF, TopNEncoder.UTF8, true, false);
        SharedMinCompetitive.Supplier supplier = new SharedMinCompetitive.Supplier(breaker, List.of(key0, key1));
        factory.setMinCompetitiveSupplier(supplier, "value", ElementType.LONG, false, false);

        SourceOperator first = factory.get(driverContext());
        SourceOperator second = factory.get(driverContext());
        try {
            assertEquals(2, reader.thresholds.size());
            assertThat(reader.thresholds.get(1), sameInstance(reader.thresholds.get(0)));
            assertEquals(ElementType.LONG, reader.thresholds.getFirst().elementType());
            // SharedMinCompetitive charges lazily on offer; publish a bound so breaker accounting is also exercised.
            try (SharedMinCompetitive held = supplier.get()) {
                assertTrue(held.offer(new BytesRef(new byte[] { 1, 2, 3, 4 })));
            }
            assertThat(breaker.getUsed(), greaterThan(0L));

            reader.completeAll();
        } finally {
            first.close();
            // Still held by second operator when only first is closed
            assertThat(breaker.getUsed(), greaterThan(0L));
            second.close();
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testSliceQueueBestFirstReorderAndPreOpenSkipZeroOpens() {
        List<StoragePath> openedPaths = new ArrayList<>();
        StorageProvider trackingStorage = new TestStorageProvider() {
            @Override
            public StorageObject newObject(StoragePath path) {
                synchronized (openedPaths) {
                    openedPaths.add(path);
                }
                return super.newObject(path);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length) {
                return newObject(path);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
                return newObject(path);
            }
        };
        CountingReader reader = new CountingReader(false);
        FileSplit low = splitWithRange("s3://bucket/low.parquet", "value", 1L, 5L, 0L);
        FileSplit tie = splitWithRange("s3://bucket/tie.parquet", "value", 10L, 15L, 0L);
        FileSplit high = splitWithRange("s3://bucket/high.parquet", "value", 20L, 30L, 0L);
        // Queue starts worst-first [high, tie, low]; DESC best-first reorders to [high, tie, low],
        // ASC best-first reorders to [low, tie, high].
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(high, tie, low));
        AsyncExternalSourceOperatorFactory factory = AsyncExternalSourceOperatorFactory.builder(
            trackingStorage,
            reader,
            PATH,
            ATTRIBUTES,
            100,
            10,
            Runnable::run
        ).sliceQueue(queue).build();

        SharedNumericThreshold.Supplier supplier = new SharedNumericThreshold.Supplier(true, false);
        SharedNumericThreshold channel = supplier.get();
        // Publish bound=10 before execution: low [1..5] and tie [10..15] must open; high [20..30] must skip with 0 opens.
        channel.offer(10L);
        factory.setNumericThresholdSupplier(supplier, "value", ElementType.LONG, true, false);
        factory.reorderSplitsForThreshold();

        // First split claimed must be low (reordered best-first for ASC), tie stays, high is skipped.
        SourceOperator operator = factory.get(driverContext());
        operator.close();
        channel.close();

        assertEquals(2, reader.reads.get());
        assertEquals(1, queue.skippedByThreshold());
        assertEquals(List.of(StoragePath.of("s3://bucket/low.parquet"), StoragePath.of("s3://bucket/tie.parquet")), openedPaths);
    }

    public void testCoalescedSplitSkipsDominatedLeavesBeforeOpen() {
        List<StoragePath> openedPaths = new ArrayList<>();
        StorageProvider trackingStorage = new TestStorageProvider() {
            @Override
            public StorageObject newObject(StoragePath path) {
                synchronized (openedPaths) {
                    openedPaths.add(path);
                }
                return super.newObject(path);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length) {
                return newObject(path);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
                return newObject(path);
            }
        };
        CountingReader reader = new CountingReader(false);
        FileSplit low = splitWithRange("s3://bucket/low.parquet", "value", 1L, 5L, 0L);
        FileSplit high = splitWithRange("s3://bucket/high.parquet", "value", 20L, 30L, 0L);
        CoalescedSplit coalesced = new CoalescedSplit("test", List.of(low, high));
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(coalesced));
        AsyncExternalSourceOperatorFactory factory = AsyncExternalSourceOperatorFactory.builder(
            trackingStorage,
            reader,
            PATH,
            ATTRIBUTES,
            100,
            10,
            Runnable::run
        ).sliceQueue(queue).build();

        SharedNumericThreshold.Supplier supplier = new SharedNumericThreshold.Supplier(true, false);
        SharedNumericThreshold channel = supplier.get();
        channel.offer(10L);
        factory.setNumericThresholdSupplier(supplier, "value", ElementType.LONG, true, false);
        factory.reorderSplitsForThreshold();

        SourceOperator operator = factory.get(driverContext());
        operator.close();
        channel.close();

        assertEquals(1, reader.reads.get());
        assertEquals(1, queue.skippedByThreshold());
        assertEquals(List.of(StoragePath.of("s3://bucket/low.parquet")), openedPaths);
    }

    public void testUnknownNullCountAndAbsentColumnDoNotFalseSkip() {
        List<StoragePath> openedPaths = new ArrayList<>();
        StorageProvider trackingStorage = new TestStorageProvider() {
            @Override
            public StorageObject newObject(StoragePath path) {
                synchronized (openedPaths) {
                    openedPaths.add(path);
                }
                return super.newObject(path);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length) {
                return newObject(path);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
                return newObject(path);
            }
        };
        CountingReader reader = new CountingReader(false);

        // Case 1: unknown nullCount == -1 under NULLS FIRST must NOT be skipped even if range is dominated
        FileSplit unknownNullCount = splitWithRange("s3://bucket/unknown_nulls.csv", "value", 100L, 200L, -1L);
        ExternalSliceQueue q1 = new ExternalSliceQueue(List.of(unknownNullCount));
        AsyncExternalSourceOperatorFactory f1 = AsyncExternalSourceOperatorFactory.builder(
            trackingStorage,
            reader,
            PATH,
            ATTRIBUTES,
            100,
            10,
            Runnable::run
        ).sliceQueue(q1).build();
        SharedNumericThreshold.Supplier sup1 = new SharedNumericThreshold.Supplier(true, true);
        SharedNumericThreshold ch1 = sup1.get();
        ch1.offer(10L);
        f1.setNumericThresholdSupplier(sup1, "value", ElementType.LONG, true, true);
        f1.reorderSplitsForThreshold();
        f1.get(driverContext()).close();
        ch1.close();
        assertEquals(0, q1.skippedByThreshold());
        assertEquals(1, openedPaths.size());

        openedPaths.clear();
        // Case 2: absent column (hasColumn == false) under NULLS LAST must NOT be skipped as all-null
        SplitStats.Builder otherColBuilder = new SplitStats.Builder().rowCount(10);
        otherColBuilder.addColumn("other", 0L, 1L, 2L, 8L);
        FileSplit absentColSplit = FileSplit.withSplitStats(
            "test",
            StoragePath.of("s3://bucket/partial.csv"),
            0,
            1024,
            "csv",
            Map.of(),
            Map.of(),
            null,
            otherColBuilder.build()
        );
        ExternalSliceQueue q2 = new ExternalSliceQueue(List.of(absentColSplit));
        AsyncExternalSourceOperatorFactory f2 = AsyncExternalSourceOperatorFactory.builder(
            trackingStorage,
            reader,
            PATH,
            ATTRIBUTES,
            100,
            10,
            Runnable::run
        ).sliceQueue(q2).build();
        SharedNumericThreshold.Supplier sup2 = new SharedNumericThreshold.Supplier(true, false);
        SharedNumericThreshold ch2 = sup2.get();
        ch2.offer(10L);
        f2.setNumericThresholdSupplier(sup2, "value", ElementType.LONG, true, false);
        f2.reorderSplitsForThreshold();
        f2.get(driverContext()).close();
        ch2.close();
        assertEquals(0, q2.skippedByThreshold());
        assertEquals(1, openedPaths.size());
    }

    private static FileSplit splitWithRange(String path, String column, long min, long max, long nullCount) {
        SplitStats.Builder builder = new SplitStats.Builder().rowCount(10);
        builder.addColumn(column, nullCount, min, max, 8L);
        return FileSplit.withSplitStats("test", StoragePath.of(path), 0, 1024, "parquet", Map.of(), Map.of(), null, builder.build());
    }

    private static AsyncExternalSourceOperatorFactory.Builder baseFactory(FormatReader reader) {
        return AsyncExternalSourceOperatorFactory.builder(new TestStorageProvider(), reader, PATH, ATTRIBUTES, 100, 10, Runnable::run);
    }

    private static void installThreshold(AsyncExternalSourceOperatorFactory factory, boolean nullsFirst) {
        SharedNumericThreshold.Supplier supplier = new SharedNumericThreshold.Supplier(true, nullsFirst);
        factory.setNumericThresholdSupplier(supplier, "value", ElementType.LONG, true, nullsFirst);
    }

    private static SharedNumericThreshold installExhaustedThreshold(AsyncExternalSourceOperatorFactory factory) {
        SharedNumericThreshold.Supplier supplier = new SharedNumericThreshold.Supplier(true, true);
        SharedNumericThreshold threshold = supplier.get();
        threshold.markNoFurtherCandidates();
        factory.setNumericThresholdSupplier(supplier, "value", ElementType.LONG, true, true);
        return threshold;
    }

    private static DriverContext driverContext() {
        DriverContext driverContext = mock(DriverContext.class);
        when(driverContext.blockFactory()).thenReturn(BLOCK_FACTORY);
        doAnswer(inv -> null).when(driverContext).addAsyncAction();
        doAnswer(inv -> null).when(driverContext).removeAsyncAction();
        return driverContext;
    }

    private static CloseableIterator<Page> emptyIterator() {
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public Page next() {
                throw new NoSuchElementException();
            }

            @Override
            public void close() {}
        };
    }

    private static class CountingReader implements NoConfigFormatReader, DynamicThresholdAware {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final AtomicInteger reads;
        private final DynamicThreshold threshold;

        CountingReader(boolean ignored) {
            this(new AtomicInteger(), null);
        }

        private CountingReader(AtomicInteger reads, DynamicThreshold threshold) {
            this.reads = reads;
            this.threshold = threshold;
        }

        @Override
        public FormatReader withDynamicThreshold(DynamicThreshold threshold) {
            return new CountingReader(reads, threshold);
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return null;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            assertNotNull(threshold);
            reads.incrementAndGet();
            return emptyIterator();
        }

        @Override
        public String formatName() {
            return "counting";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".parquet");
        }

        @Override
        public void close() {}
    }

    private static class ManualAsyncReader implements NoConfigFormatReader, DynamicThresholdAware {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final AtomicInteger asyncReads;
        private final List<DynamicThreshold> thresholds;
        private final List<ActionListener<CloseableIterator<Page>>> listeners;
        private final DynamicThreshold threshold;

        ManualAsyncReader() {
            this(new AtomicInteger(), new ArrayList<>(), new ArrayList<>(), null);
        }

        private ManualAsyncReader(
            AtomicInteger asyncReads,
            List<DynamicThreshold> thresholds,
            List<ActionListener<CloseableIterator<Page>>> listeners,
            DynamicThreshold threshold
        ) {
            this.asyncReads = asyncReads;
            this.thresholds = thresholds;
            this.listeners = listeners;
            this.threshold = threshold;
        }

        @Override
        public FormatReader withDynamicThreshold(DynamicThreshold threshold) {
            thresholds.add(threshold);
            return new ManualAsyncReader(asyncReads, thresholds, listeners, threshold);
        }

        @Override
        public boolean supportsNativeAsync() {
            return true;
        }

        @Override
        public void readAsync(
            StorageObject object,
            FormatReadContext context,
            java.util.concurrent.Executor executor,
            ExternalReadCounters readCounters,
            ActionListener<CloseableIterator<Page>> listener
        ) {
            asyncReads.incrementAndGet();
            listeners.add(listener);
        }

        void completeAll() {
            List<ActionListener<CloseableIterator<Page>>> pending = List.copyOf(listeners);
            listeners.clear();
            for (ActionListener<CloseableIterator<Page>> listener : pending) {
                listener.onResponse(emptyIterator());
            }
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return null;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            return emptyIterator();
        }

        @Override
        public String formatName() {
            return "manual-async";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".parquet");
        }

        @Override
        public void close() {}
    }

    private static class TestStorageProvider implements StorageProvider {
        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null; // directory-aware listing is irrelevant to this test double
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            return new TestStorageObject(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return new TestStorageObject(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return new TestStorageObject(path);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean exists(StoragePath path) {
            return true;
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public void close() {}
    }

    private static class TestStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;

        TestStorageObject(StoragePath path) {
            this.path = path;
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(new byte[0]);
        }

        @Override
        public InputStream newStream(long position, long length) {
            return new ByteArrayInputStream(new byte[0]);
        }

        @Override
        public long length() {
            return 0;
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
            return path;
        }
    }
}
