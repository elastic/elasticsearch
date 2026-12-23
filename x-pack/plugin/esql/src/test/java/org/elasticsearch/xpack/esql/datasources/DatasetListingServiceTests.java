/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ListingCacheKey;
import org.elasticsearch.xpack.esql.datasources.glob.ListingExtents;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;

/** Tests for {@link DatasetListingService} coalescing and leader-failure cancellation translation. */
public class DatasetListingServiceTests extends ESTestCase {

    private static final String GLOB = "s3://bucket/data/*/*.csv";

    private static Settings cacheEnabled() {
        return Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
    }

    /**
     * When {@code leaderFailureAsCancellation} is {@code true}, a non-cancellation failure on the leader is
     * translated to {@link TaskCancelledException} so waiting query followers transparently retry as leader.
     */
    public void testLeaderFailureAsCancellationRetriesWaitingFollower() throws Exception {
        CountDownLatch leaderInFlight = new CountDownLatch(1);
        CountDownLatch releaseLeader = new CountDownLatch(1);
        FailFirstListingProvider provider = new FailFirstListingProvider(
            leaderInFlight,
            releaseLeader,
            new IOException("transient store error")
        );
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(cacheEnabled())) {
            DatasetListingService service = new DatasetListingService(Settings.EMPTY, cache, null, null, null);
            PlainActionFuture<FileList> leader = new PlainActionFuture<>();
            PlainActionFuture<FileList> follower = new PlainActionFuture<>();

            service.cachedListingAsync(
                GLOB,
                StoragePath.of(GLOB),
                provider,
                "",
                "",
                null,
                Map.of(),
                bytes -> {},
                () -> false,
                4,
                executor,
                k -> {},
                ListingExtents.UNBOUNDED,
                leader,
                null,
                true
            );

            assertTrue("leader did not enter listing", leaderInFlight.await(10, TimeUnit.SECONDS));

            // Leader's flight is registered in InFlightCache; follower attaches before leader is released.
            service.cachedListingAsync(
                GLOB,
                StoragePath.of(GLOB),
                provider,
                "",
                "",
                null,
                Map.of(),
                bytes -> {},
                () -> false,
                4,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                k -> {},
                ListingExtents.UNBOUNDED,
                follower
            );
            assertFalse("follower should wait on leader flight", follower.isDone());

            releaseLeader.countDown();

            ExecutionException leaderErr = expectThrows(ExecutionException.class, leader::get);
            assertThat(leaderErr.getCause(), instanceOf(TaskCancelledException.class));
            assertThat(leaderErr.getCause().getMessage(), containsString("listing warm aborted"));
            assertThat(leaderErr.getCause().getCause(), instanceOf(UncheckedIOException.class));
            assertThat(leaderErr.getCause().getCause().getCause(), instanceOf(IOException.class));

            FileList followerListing = follower.get(10, TimeUnit.SECONDS);
            assertEquals(2, followerListing.fileCount());
            assertEquals("follower should have retried listing after leader aborted", 3, provider.listObjectsCalls.get());
        } finally {
            terminate(executor);
        }
    }

    /**
     * Bounded async loads tag complete results with the pre-probe canonical key and generation for
     * both leader and coalesced follower, leave listings untagged when invalidated before delivery,
     * and never tag unbounded async loads.
     */
    public void testAsyncBoundedDeliveryTagsCompleteAndLeavesInvalidatedUntagged() throws Exception {
        ListingCacheKey canonicalKey = DatasetListingService.listingCacheKey(
            GLOB,
            StoragePath.of(GLOB),
            "",
            "",
            null,
            Map.of(),
            ListingExtents.UNBOUNDED,
            null
        );
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch release1 = new CountDownLatch(1);
        CountDownLatch release2 = new CountDownLatch(1);
        CountDownLatch release3 = new CountDownLatch(1);
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(cacheEnabled())) {
            try {
                DatasetListingService service = new DatasetListingService(Settings.EMPTY, cache, null, null, null);

                // Case 1: uninvalidated bounded async load tags both leader and coalesced follower.
                CountDownLatch inFlight1 = new CountDownLatch(1);
                BlockingListingProvider p1 = new BlockingListingProvider(inFlight1, release1);
                long genBefore1 = cache.captureListingGeneration(canonicalKey);
                PlainActionFuture<FileList> leader1 = new PlainActionFuture<>();
                PlainActionFuture<FileList> follower1 = new PlainActionFuture<>();
                executor.execute(
                    () -> service.cachedListingAsync(
                        GLOB,
                        StoragePath.of(GLOB),
                        p1,
                        "",
                        "",
                        null,
                        Map.of(),
                        bytes -> {},
                        () -> false,
                        4,
                        EsExecutors.DIRECT_EXECUTOR_SERVICE,
                        k -> {},
                        new ListingExtents(100),
                        leader1,
                        null,
                        false
                    )
                );
                assertTrue("leader1 did not enter listing", inFlight1.await(10, TimeUnit.SECONDS));
                service.cachedListingAsync(
                    GLOB,
                    StoragePath.of(GLOB),
                    p1,
                    "",
                    "",
                    null,
                    Map.of(),
                    bytes -> {},
                    () -> false,
                    4,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    k -> {},
                    new ListingExtents(100),
                    follower1,
                    null,
                    false
                );
                release1.countDown();
                FileList leaderList1 = leader1.get(10, TimeUnit.SECONDS);
                FileList followerList1 = follower1.get(10, TimeUnit.SECONDS);
                FileList.CanonicalListingProvenance expected1 = new FileList.CanonicalListingProvenance(canonicalKey, genBefore1);
                assertEquals(expected1, leaderList1.canonicalListingProvenance());
                assertEquals(expected1, followerList1.canonicalListingProvenance());

                // Case 1b: subsequent cache-hit bounded async load still delivers matching provenance.
                PlainActionFuture<FileList> cacheHit = new PlainActionFuture<>();
                service.cachedListingAsync(
                    GLOB,
                    StoragePath.of(GLOB),
                    p1,
                    "",
                    "",
                    null,
                    Map.of(),
                    bytes -> {},
                    () -> false,
                    4,
                    executor,
                    k -> {},
                    new ListingExtents(100),
                    cacheHit,
                    null,
                    false
                );
                assertEquals(expected1, cacheHit.get(10, TimeUnit.SECONDS).canonicalListingProvenance());

                // Case 2: unbounded async load stays untagged.
                cache.clearAll();
                CountDownLatch inFlight2 = new CountDownLatch(1);
                BlockingListingProvider p2 = new BlockingListingProvider(inFlight2, release2);
                PlainActionFuture<FileList> unbounded = new PlainActionFuture<>();
                executor.execute(
                    () -> service.cachedListingAsync(
                        GLOB,
                        StoragePath.of(GLOB),
                        p2,
                        "",
                        "",
                        null,
                        Map.of(),
                        bytes -> {},
                        () -> false,
                        4,
                        EsExecutors.DIRECT_EXECUTOR_SERVICE,
                        k -> {},
                        ListingExtents.UNBOUNDED,
                        unbounded,
                        null,
                        false
                    )
                );
                assertTrue("unbounded did not enter listing", inFlight2.await(10, TimeUnit.SECONDS));
                release2.countDown();
                assertNull(unbounded.get(10, TimeUnit.SECONDS).canonicalListingProvenance());

                // Case 3: invalidation during bounded async load leaves delivered listing untagged.
                cache.clearAll();
                CountDownLatch inFlight3 = new CountDownLatch(1);
                BlockingListingProvider p3 = new BlockingListingProvider(inFlight3, release3);
                PlainActionFuture<FileList> invalidated = new PlainActionFuture<>();
                executor.execute(
                    () -> service.cachedListingAsync(
                        GLOB,
                        StoragePath.of(GLOB),
                        p3,
                        "",
                        "",
                        null,
                        Map.of(),
                        bytes -> {},
                        () -> false,
                        4,
                        EsExecutors.DIRECT_EXECUTOR_SERVICE,
                        k -> {},
                        new ListingExtents(100),
                        invalidated,
                        null,
                        false
                    )
                );
                assertTrue("invalidated did not enter listing", inFlight3.await(10, TimeUnit.SECONDS));
                cache.invalidateListingsAt(StoragePath.of(GLOB), "");
                release3.countDown();
                assertNull(invalidated.get(10, TimeUnit.SECONDS).canonicalListingProvenance());
            } finally {
                release1.countDown();
                release2.countDown();
                release3.countDown();
                terminate(executor);
            }
        }
    }

    private static final class BlockingListingProvider implements StorageProvider {
        private final CountDownLatch inFlight;
        private final CountDownLatch release;
        private final List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/data/d1/a.csv"), 10, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/data/d2/b.csv"), 10, Instant.EPOCH)
        );

        BlockingListingProvider(CountDownLatch inFlight, CountDownLatch release) {
            this.inFlight = inFlight;
            this.release = release;
        }

        @Override
        public boolean listsInKeyOrder() {
            return true;
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            inFlight.countDown();
            try {
                if (release.await(10, TimeUnit.SECONDS) == false) {
                    throw new IllegalStateException("timed out waiting for release");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("interrupted", e);
            }
            String p = prefix.toString().endsWith("/") ? prefix.toString() : prefix + "/";
            Iterator<StorageEntry> it = entries.stream().filter(e -> e.path().toString().startsWith(p)).iterator();
            return new StorageIterator() {
                @Override
                public boolean hasNext() {
                    return it.hasNext();
                }

                @Override
                public StorageEntry next() {
                    return it.next();
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return new StorageChildren(List.of(), List.of(StoragePath.of("s3://bucket/data/d1"), StoragePath.of("s3://bucket/data/d2")));
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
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

    /**
     * Without {@code leaderFailureAsCancellation}, a leader's failure propagates unchanged to
     * waiting followers without triggering a retry.
     */
    public void testDefaultLeaderFailurePropagatesToWaitingFollower() throws Exception {
        CountDownLatch leaderInFlight = new CountDownLatch(1);
        CountDownLatch releaseLeader = new CountDownLatch(1);
        FailFirstListingProvider provider = new FailFirstListingProvider(
            leaderInFlight,
            releaseLeader,
            new UncheckedIOException(new IOException("transient store error"))
        );
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(cacheEnabled())) {
            DatasetListingService service = new DatasetListingService(Settings.EMPTY, cache, null, null, null);
            PlainActionFuture<FileList> leader = new PlainActionFuture<>();
            PlainActionFuture<FileList> follower = new PlainActionFuture<>();

            service.cachedListingAsync(
                GLOB,
                StoragePath.of(GLOB),
                provider,
                "",
                "",
                null,
                Map.of(),
                bytes -> {},
                () -> false,
                4,
                executor,
                k -> {},
                ListingExtents.UNBOUNDED,
                leader
            );

            assertTrue("leader did not enter listing", leaderInFlight.await(10, TimeUnit.SECONDS));

            service.cachedListingAsync(
                GLOB,
                StoragePath.of(GLOB),
                provider,
                "",
                "",
                null,
                Map.of(),
                bytes -> {},
                () -> false,
                4,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                k -> {},
                ListingExtents.UNBOUNDED,
                follower
            );
            assertFalse("follower should wait on leader flight", follower.isDone());

            releaseLeader.countDown();

            ExecutionException leaderErr = expectThrows(ExecutionException.class, leader::get);
            assertThat(leaderErr.getCause(), instanceOf(UncheckedIOException.class));
            ExecutionException followerErr = expectThrows(ExecutionException.class, follower::get);
            assertThat(followerErr.getCause(), instanceOf(UncheckedIOException.class));
            assertEquals("follower should not retry on ordinary leader failure", 1, provider.listObjectsCalls.get());
        } finally {
            terminate(executor);
        }
    }

    /** Already-cancelled leader failures pass through unchanged without double-wrapping. */
    public void testLeaderTaskCancelledPassesThroughUnchanged() throws Exception {
        CountDownLatch leaderInFlight = new CountDownLatch(1);
        CountDownLatch releaseLeader = new CountDownLatch(1);
        TaskCancelledException original = new TaskCancelledException("caller cancelled");
        FailFirstListingProvider provider = new FailFirstListingProvider(leaderInFlight, releaseLeader, original);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(cacheEnabled())) {
            DatasetListingService service = new DatasetListingService(Settings.EMPTY, cache, null, null, null);
            PlainActionFuture<FileList> leader = new PlainActionFuture<>();
            PlainActionFuture<FileList> follower = new PlainActionFuture<>();

            service.cachedListingAsync(
                GLOB,
                StoragePath.of(GLOB),
                provider,
                "",
                "",
                null,
                Map.of(),
                bytes -> {},
                () -> false,
                4,
                executor,
                k -> {},
                ListingExtents.UNBOUNDED,
                leader,
                null,
                true
            );

            assertTrue("leader did not enter listing", leaderInFlight.await(10, TimeUnit.SECONDS));

            service.cachedListingAsync(
                GLOB,
                StoragePath.of(GLOB),
                provider,
                "",
                "",
                null,
                Map.of(),
                bytes -> {},
                () -> false,
                4,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                k -> {},
                ListingExtents.UNBOUNDED,
                follower
            );

            releaseLeader.countDown();

            ExecutionException leaderErr = expectThrows(ExecutionException.class, leader::get);
            assertSame(original, leaderErr.getCause());
            assertEquals(2, follower.get(10, TimeUnit.SECONDS).fileCount());
        } finally {
            terminate(executor);
        }
    }

    /**
     * Slicing a cached unbounded listing down to {@code maxFiles} must re-detect Hive partition columns
     * over the sliced prefix rather than inheriting the unbounded listing's partition metadata.
     */
    public void testSliceToBoundsPreservesPrefixPartitionColumnsWhenTailLacksPartition() throws Exception {
        String glob = "s3://bucket/data/*/*.parquet";
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/data/year=2026/part-0.parquet"), 100L, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/data/year=2026/part-1.parquet"), 100L, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/data/year=2026/part-2.parquet"), 100L, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/data/zz_other/part-3.parquet"), 100L, Instant.EPOCH)
        );
        List<StoragePath> children = List.of(StoragePath.of("s3://bucket/data/year=2026"), StoragePath.of("s3://bucket/data/zz_other"));
        StorageProvider coldProvider = new StaticListingProvider(entries, children);
        StorageProvider warmProvider = new StaticListingProvider(entries, children);
        try (
            ExternalSourceCacheService coldCache = new ExternalSourceCacheService(cacheEnabled());
            ExternalSourceCacheService warmCache = new ExternalSourceCacheService(cacheEnabled())
        ) {
            DatasetListingService coldService = new DatasetListingService(Settings.EMPTY, coldCache, null, null, null);
            PlainActionFuture<FileList> coldBoundedFuture = new PlainActionFuture<>();
            coldService.cachedListingAsync(
                glob,
                StoragePath.of(glob),
                coldProvider,
                "",
                "",
                null,
                Map.of(),
                bytes -> {},
                () -> false,
                1,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                k -> {},
                new ListingExtents(1),
                coldBoundedFuture
            );
            FileList coldBounded = coldBoundedFuture.get(10, TimeUnit.SECONDS);
            assertTrue(coldBounded.isTruncated());
            assertEquals(1, coldBounded.fileCount());
            assertEquals(Set.of("year"), coldBounded.partitionMetadata().partitionColumns().keySet());

            DatasetListingService warmService = new DatasetListingService(Settings.EMPTY, warmCache, null, null, null);
            PlainActionFuture<FileList> unboundedFuture = new PlainActionFuture<>();
            warmService.cachedListingAsync(
                glob,
                StoragePath.of(glob),
                warmProvider,
                "",
                "",
                null,
                Map.of(),
                bytes -> {},
                () -> false,
                1,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                k -> {},
                ListingExtents.UNBOUNDED,
                unboundedFuture
            );
            FileList unbounded = unboundedFuture.get(10, TimeUnit.SECONDS);
            assertFalse(unbounded.isTruncated());
            assertEquals(4, unbounded.fileCount());
            assertTrue(unbounded.partitionMetadata() == null || unbounded.partitionMetadata().partitionColumns().isEmpty());

            PlainActionFuture<FileList> warmBoundedFuture = new PlainActionFuture<>();
            warmService.cachedListingAsync(
                glob,
                StoragePath.of(glob),
                warmProvider,
                "",
                "",
                null,
                Map.of(),
                bytes -> {},
                () -> false,
                1,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                k -> {},
                new ListingExtents(1),
                warmBoundedFuture
            );
            FileList warmBounded = warmBoundedFuture.get(10, TimeUnit.SECONDS);
            assertTrue(warmBounded.isTruncated());
            assertEquals(1, warmBounded.fileCount());
            assertEquals(Set.of("year"), warmBounded.partitionMetadata().partitionColumns().keySet());
        }
    }

    private static final class StaticListingProvider implements StorageProvider {
        private final List<StorageEntry> entries;
        private final List<StoragePath> children;

        private StaticListingProvider(List<StorageEntry> entries, List<StoragePath> children) {
            this.entries = entries;
            this.children = children;
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            String p = prefix.toString().endsWith("/") ? prefix.toString() : prefix + "/";
            Iterator<StorageEntry> it = entries.stream().filter(e -> e.path().toString().startsWith(p)).iterator();
            return new StorageIterator() {
                @Override
                public boolean hasNext() {
                    return it.hasNext();
                }

                @Override
                public StorageEntry next() {
                    return it.next();
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return new StorageChildren(List.of(), children);
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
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

    private static final class FailFirstListingProvider implements StorageProvider {
        private final CountDownLatch leaderInFlight;
        private final CountDownLatch releaseLeader;
        private final RuntimeException firstFailure;
        final AtomicInteger listObjectsCalls = new AtomicInteger();

        private final List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/data/d1/a.csv"), 10, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/data/d2/b.csv"), 10, Instant.EPOCH)
        );

        FailFirstListingProvider(CountDownLatch leaderInFlight, CountDownLatch releaseLeader, Exception firstFailure) {
            this.leaderInFlight = leaderInFlight;
            this.releaseLeader = releaseLeader;
            this.firstFailure = firstFailure instanceof RuntimeException re
                ? re
                : new UncheckedIOException(firstFailure instanceof IOException ioe ? ioe : new IOException(firstFailure));
        }

        @Override
        public boolean listsInKeyOrder() {
            return true;
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            if (listObjectsCalls.getAndIncrement() == 0) {
                leaderInFlight.countDown();
                try {
                    if (releaseLeader.await(10, TimeUnit.SECONDS) == false) {
                        throw new AssertionError("timed out waiting for releaseLeader");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("interrupted", e);
                }
                throw firstFailure;
            }
            String p = prefix.toString().endsWith("/") ? prefix.toString() : prefix + "/";
            Iterator<StorageEntry> it = entries.stream().filter(e -> e.path().toString().startsWith(p)).iterator();
            return new StorageIterator() {
                @Override
                public boolean hasNext() {
                    return it.hasNext();
                }

                @Override
                public StorageEntry next() {
                    return it.next();
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return new StorageChildren(List.of(), List.of(StoragePath.of("s3://bucket/data/d1"), StoragePath.of("s3://bucket/data/d2")));
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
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
}
