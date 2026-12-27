/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.apache.logging.log4j.Level;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.unit.MemorySizeValue;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.operator.ThreadCpuTimer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.xpack.esql.action.PlanningCpuTracker;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.FileSetFingerprint;
import org.elasticsearch.xpack.esql.datasources.HivePartitionDetector;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.SplitStats;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.WarningSinks;
import org.elasticsearch.xpack.esql.datasources.glob.CompactListingCodec;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIoAffinity;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongFunction;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;

public class ExternalSourceCacheServiceTests extends ESTestCase {
    private static final Map<String, Object> HIVE_ON = Map.of();

    private static Settings defaultSettings() {
        return Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
    }

    private static Settings withSchemaTtl(String ttl) {
        return Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.schema.ttl", ttl)
            .build();
    }

    /** The dataset aggregate expires on the listing clock, not the schema one. */
    private static Settings withListingTtl(String ttl) {
        return Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", ttl)
            .build();
    }

    /**
     * A dataset is cached under one listing key per filter-hint set. A failed query drops every key of the datasets it read,
     * including a hint-set key the query itself did not record. It leaves another dataset's listings alone, and those of another
     * store that happens to use the same bucket and prefix.
     */
    public void testInvalidateDropsEveryHintVariantOfAUsedDataset() throws Exception {
        Settings settings = Settings.builder().put("esql.external.cache.listing.ttl", "1h").build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings)) {
            AtomicInteger loads = new AtomicInteger();
            ListingCacheKey recorded = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
            ListingCacheKey hinted = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "year=2024");
            ListingCacheKey other = ListingCacheKey.build("s3", "other", "/data/*.parquet", "", "", Map.of(), "");
            ListingCacheKey otherStore = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "other-endpoint", "", Map.of(), "");
            for (ListingCacheKey key : List.of(recorded, hinted, other, otherStore)) {
                service.getOrComputeListing(key, k -> {
                    loads.incrementAndGet();
                    return testCompactFileList();
                });
            }
            assertEquals(4, loads.get());

            service.invalidateListings(List.of(recorded));

            for (ListingCacheKey key : List.of(recorded, hinted, other, otherStore)) {
                service.getOrComputeListing(key, k -> {
                    loads.incrementAndGet();
                    return testCompactFileList();
                });
            }
            assertEquals(
                "the recorded and the hinted listing of the used dataset are read again, the other dataset and store are not",
                6,
                loads.get()
            );
        }
    }

    /**
     * Split discovery does not always record the listing key resolution used, so a missing-object retry addresses the
     * dataset by its location and storage identity. Every hint variant of that store is dropped; another dataset and
     * another endpoint stay.
     */
    public void testInvalidateListingsAtDropsEveryHintVariantOfThatLocation() throws Exception {
        Settings settings = Settings.builder().put("esql.external.cache.listing.ttl", "1h").build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings)) {
            AtomicInteger loads = new AtomicInteger();
            ListingCacheKey recorded = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
            ListingCacheKey hinted = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "year=2024");
            ListingCacheKey other = ListingCacheKey.build("s3", "other", "/data/*.parquet", "", "", Map.of(), "");
            ListingCacheKey otherStore = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "other-endpoint", "", Map.of(), "");
            for (ListingCacheKey key : List.of(recorded, hinted, other, otherStore)) {
                service.getOrComputeListing(key, k -> {
                    loads.incrementAndGet();
                    return testCompactFileList();
                });
            }
            assertEquals(4, loads.get());

            service.invalidateListingsAt(StoragePath.of("s3://bucket/data/*.parquet"), "");

            for (ListingCacheKey key : List.of(recorded, hinted, other, otherStore)) {
                service.getOrComputeListing(key, k -> {
                    loads.incrementAndGet();
                    return testCompactFileList();
                });
            }
            assertEquals("hint variants of that store are read again; another dataset and another endpoint are not", 6, loads.get());
        }
    }

    /**
     * A failed query drops only the listings and file-metadata entries it read. Another dataset's listing, which was not part of the
     * failed query, stays cached, so one rewritten object does not cost every dataset a re-listing.
     */
    public void testInvalidateDropsOnlyTheGivenListingsAndFileMetadata() throws Exception {
        Settings settings = Settings.builder().put("esql.external.cache.listing.ttl", "1h").build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings)) {
            AtomicInteger listingLoads = new AtomicInteger();
            AtomicInteger metadataLoads = new AtomicInteger();
            ListingCacheKey failed = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
            ListingCacheKey other = ListingCacheKey.build("s3", "other", "/data/*.parquet", "", "", Map.of(), "");
            FileMetadataCacheKey failedFile = new FileMetadataCacheKey("s3://bucket/data/file.parquet", "");
            FileMetadataCacheKey otherFile = new FileMetadataCacheKey("s3://other/data/file.parquet", "");
            for (ListingCacheKey key : List.of(failed, other)) {
                service.getOrComputeListing(key, k -> {
                    listingLoads.incrementAndGet();
                    return testCompactFileList();
                });
            }
            for (FileMetadataCacheKey key : List.of(failedFile, otherFile)) {
                service.getOrComputeFileMetadata(key, k -> {
                    metadataLoads.incrementAndGet();
                    return new FileMetadata(1L, 1L, "e1");
                });
            }

            service.invalidateListings(List.of(failed));
            service.invalidateFileMetadata(List.of(failedFile));

            service.getOrComputeListing(failed, k -> {
                listingLoads.incrementAndGet();
                return testCompactFileList();
            });
            service.getOrComputeListing(other, k -> {
                listingLoads.incrementAndGet();
                return testCompactFileList();
            });
            service.getOrComputeFileMetadata(failedFile, k -> {
                metadataLoads.incrementAndGet();
                return new FileMetadata(1L, 1L, "e2");
            });
            service.getOrComputeFileMetadata(otherFile, k -> {
                metadataLoads.incrementAndGet();
                return new FileMetadata(1L, 1L, "e2");
            });
            assertEquals("only the failed query's listing is read again", 3, listingLoads.get());
            assertEquals("only the failed query's file metadata is read again", 3, metadataLoads.get());
        }
    }

    /**
     * Reuse is bounded by the store's write clock, so an entry goes whether or not anything reads it and
     * reading cannot postpone that.
     */
    public void testSchemaIsNotServedPastTheWindow() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(withSchemaTtl("1ms"))) {
            SchemaCacheKey key = SchemaCacheKey.build(
                "s3://bucket/data/file.parquet",
                1000L,
                TestDatasetIdentities.identity(".parquet", "", Map.of()),
                false
            );
            service.putSchema(key, testSchemaEntry());
            assertBusy(() -> assertNull("past the window the entry is not served", service.getSchemaIfPresent(key)));

            AtomicInteger loads = new AtomicInteger();
            service.getOrComputeSchema(key, k -> {
                loads.incrementAndGet();
                return testSchemaEntry();
            });
            assertEquals("and the loader runs again, so the read is retaken", 1, loads.get());
        }
    }

    /**
     * A sub-millisecond interval still bounds reuse. Only an explicit zero removes the clock, so rounding the
     * configured value to whole milliseconds would turn the shortest interval into no interval at all.
     */
    public void testASubMillisecondIntervalStillBounds() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(withSchemaTtl("500micros"))) {
            SchemaCacheKey key = SchemaCacheKey.build(
                "s3://bucket/sub-milli.parquet",
                1000L,
                TestDatasetIdentities.identity(".parquet", "", Map.of()),
                false
            );
            service.getOrComputeSchema(key, k -> testSchemaEntry());
            assertBusy(() -> assertNull("a 500micros interval must still expire the entry", service.getSchemaIfPresent(key)));
        }
    }

    /**
     * Zero configures no clock at all, so an operator who wants the previous behaviour back sets it rather than
     * guessing at a very large value.
     */
    public void testSchemaTtlOfZeroIsUnbounded() throws Exception {
        SchemaCacheKey key = SchemaCacheKey.build(
            "s3://bucket/data/file.parquet",
            1000L,
            TestDatasetIdentities.identity(".parquet", "", Map.of()),
            false
        );
        try (
            ExternalSourceCacheService windowed = new ExternalSourceCacheService(withSchemaTtl("1ms"));
            ExternalSourceCacheService unbounded = new ExternalSourceCacheService(withSchemaTtl("0"))
        ) {
            windowed.putSchema(key, testSchemaEntry());
            unbounded.putSchema(key, testSchemaEntry());

            // The windowed store losing its entry is what dates the wait. No sleep on its own would show that
            // the unbounded store keeps its entry; outliving a store that did expire does.
            assertBusy(() -> assertNull(windowed.getSchemaIfPresent(key)));
            assertNotNull("with no window configured the entry is still served", unbounded.getSchemaIfPresent(key));
        }
    }

    /** The dataset aggregate is the glob read path's warm answer, so the window covers it as well. */
    public void testDatasetAggregateIsNotServedPastTheWindow() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(withListingTtl("1ms"))) {
            DatasetAggregateKey key = datasetKey();
            service.putDatasetAggregate(key, 123L);
            assertBusy(() -> assertNull("past the window the aggregate is not served", service.getDatasetAggregate(key)));
        }
    }

    /**
     * Expire-after-write, not after access: once the configured TTL passes, the next call re-lists exactly
     * once and the call after that is a hit again. File metadata shares the same TTL.
     */
    public void testListingAndFileMetadataExpireAfterWrite() throws Exception {
        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "200ms")
            .build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings)) {
            AtomicInteger listingLoads = new AtomicInteger();
            AtomicInteger metadataLoads = new AtomicInteger();
            ListingCacheKey listingKey = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
            FileMetadataCacheKey metadataKey = new FileMetadataCacheKey("s3://bucket/data/file.parquet", "");

            service.getOrComputeListing(listingKey, k -> {
                listingLoads.incrementAndGet();
                return testCompactFileList();
            });
            service.getOrComputeFileMetadata(metadataKey, k -> {
                metadataLoads.incrementAndGet();
                return new FileMetadata(1L, 1L);
            });
            service.getOrComputeListing(listingKey, k -> {
                listingLoads.incrementAndGet();
                return testCompactFileList();
            });
            service.getOrComputeFileMetadata(metadataKey, k -> {
                metadataLoads.incrementAndGet();
                return new FileMetadata(1L, 1L);
            });
            assertEquals(1, listingLoads.get());
            assertEquals(1, metadataLoads.get());

            // Separate waits: the two entries were written a moment apart, so one can expire while the
            // other is still fresh. A shared attempt would refresh the expired one and then fail the
            // assertion, leaving a new TTL that the retry would treat as a hit.
            assertBusy(() -> {
                int before = listingLoads.get();
                service.getOrComputeListing(listingKey, k -> {
                    listingLoads.incrementAndGet();
                    return testCompactFileList();
                });
                assertEquals(before + 1, listingLoads.get());
            });
            assertBusy(() -> {
                int before = metadataLoads.get();
                service.getOrComputeFileMetadata(metadataKey, k -> {
                    metadataLoads.incrementAndGet();
                    return new FileMetadata(1L, 1L);
                });
                assertEquals(before + 1, metadataLoads.get());
            });

            int listingsAfterExpiry = listingLoads.get();
            int metadataAfterExpiry = metadataLoads.get();
            service.getOrComputeListing(listingKey, k -> {
                listingLoads.incrementAndGet();
                return testCompactFileList();
            });
            service.getOrComputeFileMetadata(metadataKey, k -> {
                metadataLoads.incrementAndGet();
                return new FileMetadata(1L, 1L);
            });
            assertEquals(listingsAfterExpiry, listingLoads.get());
            assertEquals(metadataAfterExpiry, metadataLoads.get());
        }
    }

    public void testSchemaHitMiss() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            AtomicInteger loaderCalls = new AtomicInteger();
            SchemaCacheKey key = SchemaCacheKey.build(
                "s3://bucket/data/file.parquet",
                1000L,
                TestDatasetIdentities.identity(".parquet", "", Map.of()),
                false
            );

            SchemaCacheEntry entry1 = service.getOrComputeSchema(key, k -> {
                loaderCalls.incrementAndGet();
                return testSchemaEntry();
            });
            assertNotNull(entry1);
            assertEquals(1, loaderCalls.get());

            SchemaCacheEntry entry2 = service.getOrComputeSchema(key, k -> {
                loaderCalls.incrementAndGet();
                return testSchemaEntry();
            });
            assertSame(entry1, entry2);
            assertEquals(1, loaderCalls.get());
        }
    }

    public void testSchemaMtimeChangeInvalidates() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            AtomicInteger loaderCalls = new AtomicInteger();

            SchemaCacheKey key1 = SchemaCacheKey.build(
                "s3://bucket/data/file.parquet",
                1000L,
                TestDatasetIdentities.identity(".parquet", "", Map.of()),
                false
            );
            service.getOrComputeSchema(key1, k -> {
                loaderCalls.incrementAndGet();
                return testSchemaEntry();
            });
            assertEquals(1, loaderCalls.get());

            SchemaCacheKey key2 = SchemaCacheKey.build(
                "s3://bucket/data/file.parquet",
                2000L,
                TestDatasetIdentities.identity(".parquet", "", Map.of()),
                false
            );
            service.getOrComputeSchema(key2, k -> {
                loaderCalls.incrementAndGet();
                return testSchemaEntry();
            });
            assertEquals(2, loaderCalls.get());
        }
    }

    public void testListingHitMiss() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            AtomicInteger loaderCalls = new AtomicInteger();
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");

            FileList listing1 = service.getOrComputeListing(key, k -> {
                loaderCalls.incrementAndGet();
                return testCompactFileList();
            });
            assertNotNull(listing1);
            assertEquals(1, loaderCalls.get());
            assertNotNull(listing1);
            assertEquals(10, listing1.fileCount());
            assertNull(listing1.partitionMetadata());

            FileList listing2 = service.getOrComputeListing(key, k -> {
                loaderCalls.incrementAndGet();
                return testCompactFileList();
            });
            assertSame(listing1, listing2);
            assertEquals(1, loaderCalls.get());
        }
    }

    /** Concurrent cold misses for one key share a single compute; both callers get the leader's result. */
    public void testAsyncListingCoalescesConcurrentMisses() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
            AtomicInteger computeCalls = new AtomicInteger();
            AtomicReference<ActionListener<FileList>> leaderCompletion = new AtomicReference<>();
            PlainActionFuture<FileList> leader = new PlainActionFuture<>();
            PlainActionFuture<FileList> follower = new PlainActionFuture<>();

            service.getOrComputeListingAsync(key, l -> {
                computeCalls.incrementAndGet();
                leaderCompletion.set(l);
            }, leader);
            service.getOrComputeListingAsync(key, l -> computeCalls.incrementAndGet(), follower);
            assertEquals("the follower must not start its own listing", 1, computeCalls.get());
            assertFalse(follower.isDone());

            FileList result = testCompactFileList();
            leaderCompletion.get().onResponse(result);
            assertSame(result, leader.actionGet());
            assertSame(result, follower.actionGet());
        }
    }

    /**
     * A complete listing offered under a second address is served there without a second compute.
     * Discriminators {@code bound} / {@code unbounded} are synthetic: this test is the cache primitive,
     * not {@code GlobExpander.listingCacheDiscriminator}.
     */
    public void testPublishListingIfAbsentFillsOnlyAnEmptyAddress() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey bounded = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "bound");
            ListingCacheKey unbounded = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "unbounded");
            FileList first = testCompactFileList();
            FileList second = testCompactFileList();
            assertNotSame(first, second);

            service.getOrComputeListing(bounded, k -> first);
            service.publishListingIfAbsent(unbounded, first, service.captureListingGeneration(unbounded));
            assertSame(first, service.getOrComputeListing(unbounded, k -> {
                fail("the unbounded address must be served from the alias");
                return second;
            }));

            service.publishListingIfAbsent(unbounded, second, service.captureListingGeneration(unbounded));
            assertSame(
                "a resident entry is not replaced",
                first,
                ((ExternalSourceCacheService.CompleteListingEntry) service.listingCache().get(unbounded)).fileList()
            );
        }
    }

    public void testGetListingIfPresentReturnsCompletedWithoutBlockingOrIncrementingHits() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "unbounded");
            assertNull(service.getListingIfPresent(key));

            AtomicReference<ActionListener<FileList>> leader = new AtomicReference<>();
            PlainActionFuture<FileList> waiter = new PlainActionFuture<>();
            service.getOrComputeListingAsync(key, leader::set, waiter);
            assertNull("pending entry must return null immediately", service.getListingIfPresent(key));
            leader.get().onResponse(testCompactFileList());
            FileList completed = waiter.get();

            long hitsBefore = (Long) service.usageStats().get("listing_cache.hits");
            long missesBefore = (Long) service.usageStats().get("listing_cache.misses");
            assertSame(completed, service.getListingIfPresent(key));
            assertNull(
                service.getListingIfPresent(ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "other", "", Map.of(), "unbounded"))
            );
            assertEquals("getListingIfPresent must not increment hits", hitsBefore, service.usageStats().get("listing_cache.hits"));
            assertEquals("getListingIfPresent must not increment misses", missesBefore, service.usageStats().get("listing_cache.misses"));
            service.setEnabled(false);
            assertNull("disabled cache must return null", service.getListingIfPresent(key));
        }
    }

    public void testPublishListingIfAbsentIsNoopWhenTheCacheIsDisabled() {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            service.setEnabled(false);
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "unbounded");
            service.publishListingIfAbsent(key, testCompactFileList(), service.captureListingGeneration(key));
            assertNull("disabled cache must not retain the alias", service.listingCache().get(key));
            assertEquals(0, service.usageStats().get("listing_cache.count"));
        }
    }

    /**
     * Under InFlightCache, an alias offer loses to an active flight: the offer returns immediately without
     * completing waiters or publishing over the flight, and the leader's result becomes resident on completion.
     */
    public void testPublishListingIfAbsentDoesNotCompleteInFlightWaiters() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey unbounded = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "unbounded");
            long startGen = service.captureListingGeneration(unbounded);
            AtomicReference<ActionListener<FileList>> leaderCompletion = new AtomicReference<>();
            PlainActionFuture<FileList> waiter = new PlainActionFuture<>();
            service.getOrComputeListingAsync(unbounded, leaderCompletion::set, waiter);

            FileList alias = testCompactFileList();
            service.publishListingIfAbsent(unbounded, alias, startGen);
            assertFalse("the waiter belongs to the in-flight leader", waiter.isDone());
            assertNull("alias offer must lose to active leader", service.listingCache().getIfCompleted(unbounded));

            FileList fromLeader = testCompactFileList();
            assertNotSame(alias, fromLeader);
            leaderCompletion.get().onResponse(fromLeader);
            assertSame("waiters receive the leader's listing", fromLeader, waiter.actionGet());
            assertSame(
                fromLeader,
                ((ExternalSourceCacheService.CompleteListingEntry) service.listingCache().getIfCompleted(unbounded)).fileList()
            );

            // Pre-invalidation generation alias is rejected.
            long staleGen = service.captureListingGeneration(unbounded);
            service.invalidateListingsAt(StoragePath.of("s3://bucket/data/*.parquet"), "");
            service.publishListingIfAbsent(unbounded, alias, staleGen);
            assertNull("stale generation alias must be rejected", service.listingCache().getIfCompleted(unbounded));
        }
    }

    /** S0b-2: invalidateListingsAt routes via listingPartitionOf; invalidateListings visits each partition once. */
    public void testInvalidateListingsAtRejectsLateCompletionOfParkedFlight() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "ep1", "", Map.of(), "hint=a");
            ListingCacheKey key2 = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "ep1", "", Map.of(), "hint=b");
            AtomicReference<ActionListener<FileList>> parked = new AtomicReference<>();
            PlainActionFuture<FileList> waiter = new PlainActionFuture<>();
            service.getOrComputeListingAsync(key, parked::set, waiter);

            service.invalidateListingsAt(StoragePath.of("s3://bucket/data/*.parquet"), "ep1");

            FileList stale = testCompactFileList();
            parked.get().onResponse(stale);
            assertSame(stale, waiter.actionGet());
            assertNull("late completion after invalidateListingsAt must not populate store", service.listingCache().getIfCompleted(key));

            long genBefore = service.captureListingGeneration(key);
            service.invalidateListings(List.of(key, key2));
            assertEquals("same-partition keys must visit partition once", genBefore + 1, service.captureListingGeneration(key));

            FileList fresh = testCompactFileList();
            PlainActionFuture<FileList> next = new PlainActionFuture<>();
            service.getOrComputeListingAsync(key, l -> l.onResponse(fresh), next);
            assertSame(fresh, next.actionGet());
        }
    }

    public void testPrefixListingPublishExtendInvalidationAndCrossChainRejection() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*.csv", "ep1", "", Map.of(), "unbounded");
            List<StorageEntry> p1 = List.of(new StorageEntry(StoragePath.of("s3://bucket/data/a.csv"), 10, Instant.EPOCH));
            List<StorageEntry> p2 = List.of(new StorageEntry(StoragePath.of("s3://bucket/data/b.csv"), 20, Instant.EPOCH));
            List<StorageEntry> p1AndP2 = List.of(p1.get(0), p2.get(0));
            long gen = service.captureListingGeneration(key);
            long chainId = service.publishPrefixListingIfLonger(key, p1, "t1", 1, gen);
            assertTrue(chainId > 0);
            assertEquals(chainId, service.getPrefixListingIfPresent(key).chainId());
            assertEquals(-1L, service.publishPrefixListingIfLonger(key, p1, "t1", 1, gen));
            assertFalse(service.publishPrefetchedPage(key, "wrong-tok", p2, "t2", 2, chainId));
            assertFalse(service.publishPrefetchedPage(key, "t1", p2, "t2", 2, chainId + 1));
            assertTrue(service.publishPrefetchedPage(key, "t1", p2, "t2", 2, chainId));
            var extended = service.getPrefixListingIfPresent(key);
            assertNotNull(extended);
            assertEquals(2, extended.entries().size());
            assertEquals("t2", extended.nextToken());
            assertEquals(chainId, extended.chainId());

            // Deterministic post-read snapshot-identity race: if another writer replaces the resident prefix
            // between snapshot read and publication, the stale-snapshot append must be rejected.
            ListingCacheKey raceKey = ListingCacheKey.build("s3", "bucket", "/race/*.csv", "ep1", "", Map.of(), "unbounded");
            long raceGen = service.captureListingGeneration(raceKey);
            long raceChainId = service.publishPrefixListingIfLonger(raceKey, p1, "t1", 1, raceGen);
            assertTrue(raceChainId > 0);
            ExecutorService raceExec = Executors.newSingleThreadExecutor();
            try {
                AtomicReference<Future<Boolean>> concurrentWinner = new AtomicReference<>();
                boolean staleLost = service.publishPrefetchedPage(raceKey, "t1", p2, "t2-stale", 2, raceChainId, () -> {
                    Future<Boolean> f = raceExec.submit(
                        () -> service.publishPrefetchedPage(raceKey, "t1", p2, "t2-winner", 2, raceChainId)
                    );
                    concurrentWinner.set(f);
                    try {
                        assertTrue(f.get(10, TimeUnit.SECONDS));
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });
                assertFalse("append whose snapshot was replaced after read must lose", staleLost);
                assertTrue(concurrentWinner.get().get(10, TimeUnit.SECONDS));
                assertEquals("t2-winner", service.getPrefixListingIfPresent(raceKey).nextToken());
            } finally {
                raceExec.shutdownNow();
            }

            // Complete publish supersedes prefix via onPublish, and stale gen is rejected.
            service.publishListingIfAbsent(key, testCompactFileList(), gen);
            assertNull(service.getPrefixListingIfPresent(key));
            assertEquals(-1L, service.publishPrefixListingIfLonger(key, p1, "t1", 1, gen));

            // Active async flight blocks BOTH initial prefix publish (with a longer candidate) and tail-append (with resident prefix).
            ListingCacheKey keyAsync = ListingCacheKey.build("s3", "bucket", "/other/*.csv", "ep1", "", Map.of(), "unbounded");
            long genAsync = service.captureListingGeneration(keyAsync);
            long chainAsync = service.publishPrefixListingIfLonger(keyAsync, p1, "t1", 1, genAsync);
            assertTrue(chainAsync > 0);
            AtomicReference<ActionListener<FileList>> parked = new AtomicReference<>();
            service.getOrComputeListingAsync(keyAsync, parked::set, new PlainActionFuture<>());
            assertEquals(-1L, service.publishPrefixListingIfLonger(keyAsync, p1AndP2, "t2", 2, genAsync));
            assertFalse(service.publishPrefetchedPage(keyAsync, "t1", p2, "t2", 2, chainAsync));
            parked.get().onResponse(testCompactFileList());

            // Active sync flight blocks BOTH initial prefix publish (with a longer candidate) and tail-append (with resident prefix).
            ListingCacheKey keySync = ListingCacheKey.build("s3", "bucket", "/sync/*.csv", "ep1", "", Map.of(), "unbounded");
            long genSync = service.captureListingGeneration(keySync);
            long chainSync = service.publishPrefixListingIfLonger(keySync, p1, "t1", 1, genSync);
            assertTrue(chainSync > 0);
            CountDownLatch syncParked = new CountDownLatch(1);
            CountDownLatch releaseSync = new CountDownLatch(1);
            ExecutorService syncExec = Executors.newSingleThreadExecutor();
            try {
                Future<FileList> syncFuture = syncExec.submit(() -> service.getOrComputeListing(keySync, k -> {
                    syncParked.countDown();
                    assertTrue(releaseSync.await(10, TimeUnit.SECONDS));
                    return testCompactFileList();
                }));
                assertTrue(syncParked.await(10, TimeUnit.SECONDS));
                assertEquals(-1L, service.publishPrefixListingIfLonger(keySync, p1AndP2, "t2", 2, genSync));
                assertFalse(service.publishPrefetchedPage(keySync, "t1", p2, "t2", 2, chainSync));
                releaseSync.countDown();
                syncFuture.get(10, TimeUnit.SECONDS);
            } finally {
                syncExec.shutdownNow();
            }

            assertNotNull(service.getPrefixListingIfPresent(raceKey));
            service.clearAll();
            assertNull(service.getPrefixListingIfPresent(raceKey));
            assertNull(service.getPrefixListingIfPresent(keyAsync));
            assertNull(service.getPrefixListingIfPresent(keySync));

            // Disable/re-enable clears prefix store and starts fresh chainIds so a stale chain cannot append even on reused tokens.
            ListingCacheKey toggleKey = ListingCacheKey.build("s3", "bucket", "/toggle/*.csv", "ep1", "", Map.of(), "unbounded");
            long genBefore = service.captureListingGeneration(toggleKey);
            long chainBefore = service.publishPrefixListingIfLonger(toggleKey, p1, "t1", 1, genBefore);
            assertTrue(chainBefore > 0);
            assertNotNull(service.getPrefixListingIfPresent(toggleKey));
            service.setEnabled(false);
            service.setEnabled(true);
            assertNull(service.getPrefixListingIfPresent(toggleKey));
            long genAfter = service.captureListingGeneration(toggleKey);
            long chainAfter = service.publishPrefixListingIfLonger(toggleKey, p1, "t1", 1, genAfter);
            assertTrue(chainAfter > chainBefore);
            assertFalse(service.publishPrefetchedPage(toggleKey, "t1", p2, "t2", 2, chainBefore));
            var afterReenable = service.getPrefixListingIfPresent(toggleKey);
            assertNotNull(afterReenable);
            assertEquals(chainAfter, afterReenable.chainId());
            assertEquals(1, afterReenable.entries().size());
        }
    }

    public void testPrefixStaleGenerationAcrossDifferentStripeKeys() {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey keyA = ListingCacheKey.build("s3", "bucket", "/data/*.csv", "ep1", "", Map.of(), "hint=a");
            ListingCacheKey keyB = ListingCacheKey.build("s3", "bucket", "/data/*.csv", "ep1", "", Map.of(), "hint=b");
            assertNotEquals("keys must fall on distinct key-hash stripes", keyA.hashCode() & 63, keyB.hashCode() & 63);
            long genOld = service.captureListingGeneration(keyA);
            service.invalidateListingsAt(StoragePath.of("s3://bucket/data/*.csv"), "ep1");
            long genNew = service.captureListingGeneration(keyB);
            assertNotEquals(genOld, genNew);
            List<StorageEntry> shortEntries = List.of(new StorageEntry(StoragePath.of("s3://bucket/data/a.csv"), 10, Instant.EPOCH));
            List<StorageEntry> longEntries = List.of(
                new StorageEntry(StoragePath.of("s3://bucket/data/a.csv"), 10, Instant.EPOCH),
                new StorageEntry(StoragePath.of("s3://bucket/data/b.csv"), 10, Instant.EPOCH)
            );
            long chainOld = service.publishPrefixListingIfLonger(keyA, shortEntries, "t1", 1, genOld);
            assertEquals(-1L, chainOld);
            long chainB = service.publishPrefixListingIfLonger(keyB, shortEntries, "t1", 1, genNew);
            assertTrue(chainB > 0);
            assertEquals(chainB, service.getPrefixListingIfPresent(keyB).chainId());
            assertEquals(-1L, service.publishPrefixListingIfLonger(keyB, longEntries, "t2", 2, genOld));
            assertEquals(1, service.getPrefixListingIfPresent(keyB).entries().size());

            // Partition generation numerically equal to chainB (or advancing past it) must NOT reopen stale chain
            // nor break the live chainB: replace keyB once so a fresh chain (chainFresh > chainB) is installed,
            // then advance partition generation to equal chainFresh via unrelated-key invalidation in keyB's partition.
            assertFalse(service.invalidateIfPrefixTokenMatches(keyB, "wrong-tok", chainB));
            assertFalse(service.invalidateIfPrefixTokenMatches(keyB, "t1", chainB + 99));
            assertNotNull(service.getPrefixListingIfPresent(keyB));
            assertTrue(service.invalidateIfPrefixTokenMatches(keyB, "t1", chainB));
            assertNull(service.getPrefixListingIfPresent(keyB));

            long genFresh = service.captureListingGeneration(keyB);
            long chainFresh = service.publishPrefixListingIfLonger(keyB, shortEntries, "t1", 1, genFresh);
            assertTrue(chainFresh > chainB);
            // Bump partition generation via an unrelated dataset in keyB's partition until gen >= chainFresh.
            int partB = ExternalSourceCacheService.listingPartitionOf(
                List.of(keyB.scheme(), keyB.bucketOrContainer(), keyB.prefixAndGlob(), keyB.storageIdentity())
            );
            ListingCacheKey unrelatedInPartB = null;
            for (int i = 0; i < 10_000; i++) {
                ListingCacheKey cand = ListingCacheKey.build("s3", "bucket", "/u-" + i + "/*.csv", "ep1", "", Map.of(), "");
                int candPart = ExternalSourceCacheService.listingPartitionOf(
                    List.of(cand.scheme(), cand.bucketOrContainer(), cand.prefixAndGlob(), cand.storageIdentity())
                );
                if (candPart == partB && cand.equals(keyB) == false) {
                    unrelatedInPartB = cand;
                    break;
                }
            }
            assertNotNull(unrelatedInPartB);
            while (service.captureListingGeneration(keyB) < chainFresh) {
                service.invalidateListingsAt(StoragePath.of("s3://bucket" + unrelatedInPartB.prefixAndGlob()), "ep1");
            }
            assertEquals(chainFresh, service.captureListingGeneration(keyB));
            // Stale chainB (1) is still rejected even when partition generation == chainFresh (2), while chainFresh extends & invalidates.
            assertFalse(service.publishPrefetchedPage(keyB, "t1", longEntries.subList(1, 2), "t2", 2, chainB));
            assertFalse(service.invalidateIfPrefixTokenMatches(keyB, "t1", chainB));
            assertTrue(service.publishPrefetchedPage(keyB, "t1", longEntries.subList(1, 2), "t2", 2, chainFresh));
            assertEquals(2, service.getPrefixListingIfPresent(keyB).entries().size());
            assertTrue(service.invalidateIfPrefixTokenMatches(keyB, "t2", chainFresh));
            assertNull(service.getPrefixListingIfPresent(keyB));
        }
    }

    public void testPrefixTailAppendDoesNotRenewHeadTtl() {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings settings = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.listing.ttl", "10s")
            .build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings, clockNanos::get)) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/ttl/*.csv", "ep1", "", Map.of(), "unbounded");
            List<StorageEntry> p1 = List.of(new StorageEntry(StoragePath.of("s3://bucket/ttl/a.csv"), 10, Instant.EPOCH));
            List<StorageEntry> p2 = List.of(new StorageEntry(StoragePath.of("s3://bucket/ttl/b.csv"), 10, Instant.EPOCH));
            List<StorageEntry> p3 = List.of(new StorageEntry(StoragePath.of("s3://bucket/ttl/c.csv"), 10, Instant.EPOCH));
            List<StorageEntry> freshP1 = List.of(new StorageEntry(StoragePath.of("s3://bucket/ttl/fresh.csv"), 10, Instant.EPOCH));

            long gen1 = service.captureListingGeneration(key);
            long chain1 = service.publishPrefixListingIfLonger(key, p1, "t1", 1, gen1);
            assertTrue(chain1 > 0);

            clockNanos.set(TimeUnit.SECONDS.toNanos(9));
            assertTrue(service.publishPrefetchedPage(key, "t1", p2, "t2", 2, chain1));
            assertEquals(2, service.getPrefixListingIfPresent(key).entries().size());

            // Past the head's original 10s deadline: reads return null, tail append is rejected, and shorter fresh head replaces it.
            clockNanos.set(TimeUnit.SECONDS.toNanos(11));
            assertNull("near-expiry append must not extend head TTL", service.getPrefixListingIfPresent(key));
            assertFalse("expired snapshot must reject tail append", service.publishPrefetchedPage(key, "t2", p3, "t3", 3, chain1));

            long gen2 = service.captureListingGeneration(key);
            long chain2 = service.publishPrefixListingIfLonger(key, freshP1, "t1-new", 1, gen2);
            assertTrue("shorter fresh page 1 must replace expired prefix", chain2 > chain1);
            var refreshed = service.getPrefixListingIfPresent(key);
            assertNotNull(refreshed);
            assertEquals(chain2, refreshed.chainId());
            assertEquals(1, refreshed.entries().size());
        }
    }

    /** Complete listings keep the full 63% budget and per-entry ceiling when no prefixes occupy the listing store. */
    public void testCompleteListingKeepsFull63PercentBudgetAndPerEntryCeiling() throws Exception {
        long totalBytes = ExternalSourceCacheSettings.CACHE_SIZE.get(defaultSettings()).getBytes();
        long fullListingBudget = totalBytes - (totalBytes / 5) - (totalBytes * 3 / 20) - (totalBytes / 50);
        long fullCeiling = WeightedStore.perEntryCeiling(fullListingBudget);
        long shrunkCeiling = WeightedStore.perEntryCeiling(fullListingBudget - fullListingBudget / 4);

        List<StorageEntry> entries = new ArrayList<>(2000);
        for (int i = 0; i < 2000; i++) {
            entries.add(new StorageEntry(StoragePath.of("s3://bucket/full/part-" + i + ".parquet"), 1024L, Instant.EPOCH));
        }
        FileList bigComplete = GlobExpander.fileListOf(entries, "s3://bucket/full/*.parquet");
        assertThat(bigComplete.estimatedBytes(), greaterThan(shrunkCeiling));
        assertThat(bigComplete.estimatedBytes(), lessThan(fullCeiling));

        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey k0 = ListingCacheKey.build("s3", "bucket", "/full-0/*.parquet", "", "", Map.of(), "");
            assertSame(bigComplete, service.getOrComputeListing(k0, k -> bigComplete));
            assertSame(
                "complete listing above 3/4 ceiling must be admitted under full 63% ceiling",
                bigComplete,
                service.getListingIfPresent(k0)
            );

            // Fill > 48% of total cache (> old 47.25% shrunk slice) across distinct keys; all must remain cached.
            List<ListingCacheKey> keys = new ArrayList<>();
            keys.add(k0);
            for (int i = 1; i < 4; i++) {
                ListingCacheKey ki = ListingCacheKey.build("s3", "bucket", "/full-" + i + "/*.parquet", "", "", Map.of(), "");
                keys.add(ki);
                assertSame(bigComplete, service.getOrComputeListing(ki, k -> bigComplete));
            }
            for (ListingCacheKey k : keys) {
                assertSame("complete listing must not be evicted below full 63% budget", bigComplete, service.getListingIfPresent(k));
            }
        }
    }

    /** Prefix entries enforce the quarter per-entry ceiling and obey mutual exclusion in both directions with complete listings. */
    public void testPrefixListingEnforcesQuarterPerEntryCeilingAndCompleteBeatsPrefix() throws Exception {
        long totalBytes = ExternalSourceCacheSettings.CACHE_SIZE.get(defaultSettings()).getBytes();
        long fullListingBudget = totalBytes - (totalBytes / 5) - (totalBytes * 3 / 20) - (totalBytes / 50);
        long prefixCeiling = WeightedStore.perEntryCeiling(fullListingBudget / 4);

        List<StorageEntry> oversizedPrefix = new ArrayList<>(600);
        for (int i = 0; i < 600; i++) {
            oversizedPrefix.add(new StorageEntry(StoragePath.of("s3://bucket/pref/part-" + i + ".csv"), 100L, Instant.EPOCH));
        }
        assertThat(ExternalSourceCacheService.PrefixListingEntry.estimateBytes(oversizedPrefix.size()), greaterThan(prefixCeiling));

        List<StorageEntry> smallPrefix = oversizedPrefix.subList(0, 4);
        FileList complete = testCompactFileList();

        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey oversizedKey = ListingCacheKey.build("s3", "bucket", "/pref-big/*.csv", "ep1", "", Map.of(), "unbounded");
            long genOversized = service.captureListingGeneration(oversizedKey);
            assertEquals(-1L, service.publishPrefixListingIfLonger(oversizedKey, oversizedPrefix, "t1", 600, genOversized));
            assertNull(service.getPrefixListingIfPresent(oversizedKey));

            // Prefix -> complete: publishing a complete listing replaces the prefix at the same key.
            ListingCacheKey key1 = ListingCacheKey.build("s3", "bucket", "/pref-excl-1/*.csv", "ep1", "", Map.of(), "unbounded");
            long gen1 = service.captureListingGeneration(key1);
            assertTrue(service.publishPrefixListingIfLonger(key1, smallPrefix, "t1", 4, gen1) > 0);
            assertNotNull(service.getPrefixListingIfPresent(key1));
            assertSame(complete, service.getOrComputeListing(key1, k -> complete));
            assertSame(complete, service.getListingIfPresent(key1));
            assertNull("complete listing must replace resident prefix", service.getPrefixListingIfPresent(key1));

            // Complete -> prefix ("complete beats prefix"): publishing a prefix where a complete listing is resident is refused.
            ListingCacheKey key2 = ListingCacheKey.build("s3", "bucket", "/pref-excl-2/*.csv", "ep1", "", Map.of(), "unbounded");
            assertSame(complete, service.getOrComputeListing(key2, k -> complete));
            long gen2 = service.captureListingGeneration(key2);
            assertEquals(-1L, service.publishPrefixListingIfLonger(key2, smallPrefix, "t1", 4, gen2));
            assertNull("prefix must not overwrite resident complete listing", service.getPrefixListingIfPresent(key2));
            assertSame(complete, service.getListingIfPresent(key2));
        }
    }

    /**
     * Two callers reaching EOF concurrently on the same prefix race through the compactor barrier;
     * exactly one promotes the listing and invalidates the prefix, while the loser returns {@code false}.
     * Separately, replacing the prefix during the compactor barrier with the complete store empty pins
     * the snapshot-identity predicate on its own.
     */
    public void testTwoConcurrentPromotersAtEofExactlyOneWins() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/race/*.csv", "ep1", "", Map.of(), "unbounded");
            List<StorageEntry> p1 = List.of(new StorageEntry(StoragePath.of("s3://bucket/race/a.csv"), 10, Instant.EPOCH));
            List<StorageEntry> p2 = List.of(new StorageEntry(StoragePath.of("s3://bucket/race/b.csv"), 10, Instant.EPOCH));
            long gen = service.captureListingGeneration(key);
            long chain = service.publishPrefixListingIfLonger(key, p1, "t1", 1, gen);
            assertTrue(chain > 0);

            CyclicBarrier bothReadSnapshot = new CyclicBarrier(2);
            Callable<Boolean> promoteAtBarrier = () -> service.promotePrefixToCompleteListing(
                key,
                "t1",
                p2,
                chain,
                2L,
                100,
                1000,
                entries -> {
                    try {
                        bothReadSnapshot.await(10, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                    return GlobExpander.compactedListingOf(entries, "s3://bucket/race/*.csv", HIVE_ON);
                }
            );
            Future<Boolean> f1 = executor.submit(promoteAtBarrier);
            Future<Boolean> f2 = executor.submit(promoteAtBarrier);

            boolean r1 = f1.get(10, TimeUnit.SECONDS);
            boolean r2 = f2.get(10, TimeUnit.SECONDS);
            assertTrue("exactly one promoter must win: r1=" + r1 + ", r2=" + r2, r1 ^ r2);
            FileList promoted = service.getListingIfPresent(key);
            assertNotNull(promoted);
            assertEquals(2, promoted.fileCount());
            assertNull("winning promotion must invalidate prefix store", service.getPrefixListingIfPresent(key));

            // Pin snapshot-identity check alone: replace prefix inside compactor while complete store stays empty.
            ListingCacheKey replaceKey = ListingCacheKey.build("s3", "bucket", "/race-id/*.csv", "ep1", "", Map.of(), "unbounded");
            long origChain = service.publishPrefixListingIfLonger(replaceKey, p1, "t1", 1, service.captureListingGeneration(replaceKey));
            long[] replacementChain = { -1L };
            assertFalse(
                "replaced prefix snapshot must refuse promotion even with empty complete store",
                service.promotePrefixToCompleteListing(replaceKey, "t1", p2, origChain, 2L, 100, 1000, entries -> {
                    assertTrue(service.invalidateIfPrefixTokenMatches(replaceKey, "t1", origChain));
                    replacementChain[0] = service.publishPrefixListingIfLonger(
                        replaceKey,
                        p1,
                        "t1-new",
                        1,
                        service.captureListingGeneration(replaceKey)
                    );
                    assertTrue(replacementChain[0] > origChain);
                    assertNull(service.getListingIfPresent(replaceKey));
                    return GlobExpander.compactedListingOf(entries, "s3://bucket/race-id/*.csv", HIVE_ON);
                })
            );
            assertNull(service.getListingIfPresent(replaceKey));
            var surviving = service.getPrefixListingIfPresent(replaceKey);
            assertNotNull(surviving);
            assertEquals(replacementChain[0], surviving.chainId());
        } finally {
            terminate(executor);
        }
    }

    /**
     * G1: a promoted listing inherits the originating chain's deadline ({@code firstPageWriteNanos + ttl})
     * and is never served past one TTL from page 1 by any read path.
     */
    public void testPromotePrefixDeadlineCapsAtOriginalChainTtl() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings settings = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.listing.ttl", "10s")
            .build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings, clockNanos::get)) {
            String pattern = "s3://bucket/g1/*.csv";
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/g1/*.csv", "ep1", "", Map.of(), "unbounded");
            List<StorageEntry> p1 = List.of(new StorageEntry(StoragePath.of("s3://bucket/g1/a.csv"), 10, Instant.EPOCH));
            List<StorageEntry> p2 = List.of(new StorageEntry(StoragePath.of("s3://bucket/g1/b.csv"), 10, Instant.EPOCH));
            List<StorageEntry> p3 = List.of(new StorageEntry(StoragePath.of("s3://bucket/g1/c.csv"), 10, Instant.EPOCH));

            long gen1 = service.captureListingGeneration(key);
            long chain1 = service.publishPrefixListingIfLonger(key, p1, "t1", 1, gen1);
            assertTrue(chain1 > 0);

            clockNanos.set(TimeUnit.SECONDS.toNanos(5));
            assertTrue(service.publishPrefetchedPage(key, "t1", p2, "t2", 2, chain1));

            clockNanos.set(TimeUnit.SECONDS.toNanos(7));
            assertTrue(
                service.promotePrefixToCompleteListing(
                    key,
                    "t2",
                    p3,
                    chain1,
                    3L,
                    100,
                    1000,
                    entries -> GlobExpander.compactedListingOf(entries, pattern, HIVE_ON)
                )
            );
            assertNull(service.getPrefixListingIfPresent(key));

            clockNanos.set(TimeUnit.SECONDS.toNanos(10) - 1L);
            FileList live = service.getListingIfPresent(key);
            assertNotNull("promoted entry must still hit before 1x TTL from page 1", live);
            assertEquals(3, live.fileCount());
            assertSame(live, service.getOrComputeListing(key, k -> {
                fail("live promoted entry must not invoke sync loader");
                return null;
            }));

            // Past 1x TTL from page 1 (promoted at t=7s): all read paths treat it as expired,
            // and reading the expired promoted entry does not count a cache hit or promote it in the LRU.
            clockNanos.set(TimeUnit.SECONDS.toNanos(10));
            assertNull("promoted entry must expire at original chain deadline", service.getListingIfPresent(key));

            clockNanos.set(TimeUnit.SECONDS.toNanos(11));
            assertNull(service.getListingIfPresent(key));
            long hitsBeforeExpiredRead = (Long) service.usageStats().get("listing_cache.hits");
            long missesBeforeExpiredRead = (Long) service.usageStats().get("listing_cache.misses");
            AtomicInteger syncLoads = new AtomicInteger();
            FileList freshSync = GlobExpander.compactedListingOf(p1, pattern, HIVE_ON);
            assertSame(freshSync, service.getOrComputeListing(key, k -> {
                syncLoads.incrementAndGet();
                return freshSync;
            }));
            assertEquals(1, syncLoads.get());
            assertEquals(
                "expired entry must not count as cache hit",
                hitsBeforeExpiredRead,
                service.usageStats().get("listing_cache.hits")
            );
            assertEquals(
                "expired entry must count as one cache miss",
                missesBeforeExpiredRead + 1L,
                service.usageStats().get("listing_cache.misses")
            );

            // Verify async path and fresh prefix admission after expiry on separate keys.
            ListingCacheKey asyncKey = ListingCacheKey.build("s3", "bucket", "/g1-async/*.csv", "ep1", "", Map.of(), "unbounded");
            long chainAsync = service.publishPrefixListingIfLonger(asyncKey, p1, "t1", 1, service.captureListingGeneration(asyncKey));
            clockNanos.set(TimeUnit.SECONDS.toNanos(18));
            assertTrue(
                service.promotePrefixToCompleteListing(
                    asyncKey,
                    "t1",
                    p2,
                    chainAsync,
                    2L,
                    100,
                    1000,
                    entries -> GlobExpander.compactedListingOf(entries, "s3://bucket/g1-async/*.csv", HIVE_ON)
                )
            );
            clockNanos.set(TimeUnit.SECONDS.toNanos(21));
            AtomicInteger asyncLoads = new AtomicInteger();
            FileList freshAsync = GlobExpander.compactedListingOf(p1, "s3://bucket/g1-async/*.csv", HIVE_ON);
            PlainActionFuture<FileList> asyncFut = new PlainActionFuture<>();
            service.getOrComputeListingAsync(asyncKey, l -> {
                asyncLoads.incrementAndGet();
                l.onResponse(freshAsync);
            }, asyncFut);
            assertSame(freshAsync, asyncFut.actionGet());
            assertEquals(1, asyncLoads.get());

            ListingCacheKey prefixReplaceKey = ListingCacheKey.build("s3", "bucket", "/g1-pfx/*.csv", "ep1", "", Map.of(), "unbounded");
            long chainReplace = service.publishPrefixListingIfLonger(
                prefixReplaceKey,
                p1,
                "t1",
                1,
                service.captureListingGeneration(prefixReplaceKey)
            );
            clockNanos.set(TimeUnit.SECONDS.toNanos(28));
            assertTrue(
                service.promotePrefixToCompleteListing(
                    prefixReplaceKey,
                    "t1",
                    p2,
                    chainReplace,
                    2L,
                    100,
                    1000,
                    entries -> GlobExpander.compactedListingOf(entries, "s3://bucket/g1-pfx/*.csv", HIVE_ON)
                )
            );
            clockNanos.set(TimeUnit.SECONDS.toNanos(31));
            long freshChain = service.publishPrefixListingIfLonger(
                prefixReplaceKey,
                p1,
                "t1-new",
                1,
                service.captureListingGeneration(prefixReplaceKey)
            );
            assertTrue("fresh prefix must replace expired promoted listing", freshChain > 0);
            assertNotNull(service.getPrefixListingIfPresent(prefixReplaceKey));
        }
    }

    public void testExpiredPromotedEntryDoesNotCountHitAndCeilingIncludesShallowWeight() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings smallCache = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "8kb")
            .put("esql.external.cache.listing.ttl", "10s")
            .build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(smallCache, clockNanos::get)) {
            long maxEntry = service.listingMaxEntryBytes();
            StoragePath path = StoragePath.of("s3://bucket/lru/a.csv");
            String pattern = "s3://bucket/lru/*.csv";
            long baseBytes = GlobExpander.compactedListingOf(List.of(new StorageEntry(path, 10, Instant.EPOCH)), pattern, HIVE_ON)
                .estimatedBytes();
            LongFunction<FileList> weightedList = targetBytes -> {
                int padChars = Math.toIntExact((targetBytes - baseBytes) / Character.BYTES);
                StoragePath paddedPath = StoragePath.of("s3://bucket/lru/a" + "p".repeat(padChars) + ".csv");
                FileList built = GlobExpander.compactedListingOf(
                    List.of(new StorageEntry(paddedPath, 10, Instant.EPOCH)),
                    pattern,
                    HIVE_ON
                );
                assertEquals(targetBytes, built.estimatedBytes());
                return built;
            };

            // Shallow wrapper weight is included in both weigher and admission ceiling.
            StorageEntry e1 = new StorageEntry(path, 10, Instant.EPOCH);
            ListingCacheKey fitKey = ListingCacheKey.build("s3", "bucket", "/ceil-fit/*.csv", "ep1", "", Map.of(), "unbounded");
            long fitChain = service.publishPrefixListingIfLonger(fitKey, List.of(e1), "t1", 1, service.captureListingGeneration(fitKey));
            long maxFileBytes = (maxEntry - ExternalSourceCacheService.LISTING_ENTRY_SHALLOW_BYTES) & ~1L;
            assertTrue(
                service.promotePrefixToCompleteListing(
                    fitKey,
                    "t1",
                    List.of(),
                    fitChain,
                    1L,
                    100,
                    100,
                    entries -> weightedList.apply(maxFileBytes)
                )
            );
            assertEquals(
                maxFileBytes + ExternalSourceCacheService.LISTING_ENTRY_SHALLOW_BYTES,
                service.usageStats().get("listing_cache.weight_bytes")
            );

            ListingCacheKey overKey = ListingCacheKey.build("s3", "bucket", "/ceil-over/*.csv", "ep1", "", Map.of(), "unbounded");
            long overChain = service.publishPrefixListingIfLonger(overKey, List.of(e1), "t1", 1, service.captureListingGeneration(overKey));
            assertFalse(
                "fileCount+shallow bytes exceeding maxEntry must refuse promotion",
                service.promotePrefixToCompleteListing(
                    overKey,
                    "t1",
                    List.of(),
                    overChain,
                    1L,
                    100,
                    100,
                    entries -> weightedList.apply(maxFileBytes + Character.BYTES)
                )
            );
            assertNull(service.getListingIfPresent(overKey));
            service.clearAll();

            // Reading an expired promoted entry (even when reload fails) must not record a cache hit.
            ListingCacheKey kExpired = ListingCacheKey.build("s3", "bucket", "/exp-stat/*.csv", "ep1", "", Map.of(), "unbounded");
            long chainExp = service.publishPrefixListingIfLonger(
                kExpired,
                List.of(e1),
                "t1",
                1,
                service.captureListingGeneration(kExpired)
            );
            long smallBytes = ((maxFileBytes / 2L) & ~1L);
            assertTrue(
                service.promotePrefixToCompleteListing(
                    kExpired,
                    "t1",
                    List.of(),
                    chainExp,
                    1L,
                    100,
                    100,
                    entries -> weightedList.apply(smallBytes)
                )
            );
            clockNanos.set(TimeUnit.SECONDS.toNanos(11));
            long hitsBefore = (Long) service.usageStats().get("listing_cache.hits");
            long missesBefore = (Long) service.usageStats().get("listing_cache.misses");
            expectThrows(
                RuntimeException.class,
                () -> service.getOrComputeListing(kExpired, k -> { throw new RuntimeException("reload failed"); })
            );
            assertEquals(hitsBefore, service.usageStats().get("listing_cache.hits"));
            assertEquals(missesBefore + 1L, service.usageStats().get("listing_cache.misses"));
        }
    }

    /**
     * An unexpired prefix entry at an UNBOUNDED key is not servable for a full listing load and
     * must record a miss (without recording a hit) in {@code listing_cache.misses}.
     */
    public void testUnexpiredPrefixEntryRecordsListingCacheMissOnFullLoad() {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/prefix-miss/*.csv", "ep1", "", Map.of(), "unbounded");
            StorageEntry e1 = new StorageEntry(StoragePath.of("s3://bucket/prefix-miss/a.csv"), 10, Instant.EPOCH);
            long chain = service.publishPrefixListingIfLonger(key, List.of(e1), "t1", 1, service.captureListingGeneration(key));
            assertTrue(chain > 0);

            long hitsBefore = (Long) service.usageStats().get("listing_cache.hits");
            long missesBefore = (Long) service.usageStats().get("listing_cache.misses");
            expectThrows(
                RuntimeException.class,
                () -> service.getOrComputeListing(key, k -> { throw new RuntimeException("full load failed"); })
            );
            assertEquals(hitsBefore, service.usageStats().get("listing_cache.hits"));
            assertEquals(missesBefore + 1L, service.usageStats().get("listing_cache.misses"));
        }
    }

    /**
     * Guards for EOF promotion: G6 pre-copy byte bound, G3 discovered/listed caps, G4 empty-total vs
     * non-empty prefix with empty tail, stale token/chain, and expired prefix snapshot.
     */
    public void testPromotePrefixGuardsExpiredCapsEmptyAndByteBound() {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings smallCache = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "256kb")
            .put("esql.external.cache.listing.ttl", "10s")
            .build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(smallCache, clockNanos::get)) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/guards/*.csv", "ep1", "", Map.of(), "unbounded");
            StorageEntry e1 = new StorageEntry(StoragePath.of("s3://bucket/guards/a.csv"), 10, Instant.EPOCH);
            StorageEntry e2 = new StorageEntry(StoragePath.of("s3://bucket/guards/b.csv"), 10, Instant.EPOCH);
            long chain = service.publishPrefixListingIfLonger(key, List.of(e1), "t1", 1, service.captureListingGeneration(key));
            assertTrue(chain > 0);

            AtomicBoolean compactorCalled = new AtomicBoolean(false);
            Function<List<StorageEntry>, FileList> trackingCompactor = entries -> {
                compactorCalled.set(true);
                return GlobExpander.compactedListingOf(entries, "s3://bucket/guards/*.csv", HIVE_ON);
            };
            // Stale token / chainId refused before copying.
            assertFalse(service.promotePrefixToCompleteListing(key, "wrong-token", List.of(e2), chain, 2L, 100, 100, trackingCompactor));
            assertFalse(service.promotePrefixToCompleteListing(key, "t1", List.of(e2), chain + 1, 2L, 100, 100, trackingCompactor));
            // G3 caps refused before copying.
            assertFalse(service.promotePrefixToCompleteListing(key, "t1", List.of(e2), chain, 2L, 1, 100, trackingCompactor));
            assertFalse(service.promotePrefixToCompleteListing(key, "t1", List.of(e2), chain, 5L, 100, 4, trackingCompactor));
            // G6 pre-copy byte bound refused before copying.
            int overMaxEntries = (int) (service.listingMaxEntryBytes() / FileList.LISTING_BYTES_PER_ENTRY) + 2;
            List<StorageEntry> oversizedTail = new ArrayList<>(overMaxEntries);
            for (int i = 0; i < overMaxEntries; i++) {
                oversizedTail.add(new StorageEntry(StoragePath.of("s3://bucket/guards/f-" + i + ".csv"), 10, Instant.EPOCH));
            }
            assertFalse(
                service.promotePrefixToCompleteListing(
                    key,
                    "t1",
                    oversizedTail,
                    chain,
                    overMaxEntries + 1L,
                    100_000,
                    100_000,
                    trackingCompactor
                )
            );
            assertFalse("guards must refuse before copying or calling compactor", compactorCalled.get());

            // G4: empty snapshot + empty tail refused; non-empty prefix + empty tail succeeds.
            ListingCacheKey emptyKey = ListingCacheKey.build("s3", "bucket", "/empty/*.csv", "ep1", "", Map.of(), "unbounded");
            long emptyChain = service.publishPrefixListingIfLonger(
                emptyKey,
                List.of(),
                "t1",
                2,
                service.captureListingGeneration(emptyKey)
            );
            assertTrue(emptyChain > 0);
            assertFalse(service.promotePrefixToCompleteListing(emptyKey, "t1", List.of(), emptyChain, 4L, 100, 100, trackingCompactor));
            assertFalse(compactorCalled.get());
            assertTrue(
                "G4: non-empty prefix with empty trailing page must promote",
                service.promotePrefixToCompleteListing(
                    key,
                    "t1",
                    List.of(),
                    chain,
                    3L,
                    100,
                    100,
                    entries -> GlobExpander.compactedListingOf(entries, "s3://bucket/guards/*.csv", HIVE_ON)
                )
            );
            assertEquals(1, service.getListingIfPresent(key).fileCount());

            // Expired prefix snapshot refused.
            ListingCacheKey expKey = ListingCacheKey.build("s3", "bucket", "/exp/*.csv", "ep1", "", Map.of(), "unbounded");
            long expChain = service.publishPrefixListingIfLonger(expKey, List.of(e1), "t1", 1, service.captureListingGeneration(expKey));
            clockNanos.set(TimeUnit.SECONDS.toNanos(11));
            assertFalse(service.promotePrefixToCompleteListing(expKey, "t1", List.of(e2), expChain, 2L, 100, 100, trackingCompactor));
            assertFalse(compactorCalled.get());
        }
    }

    /**
     * Boundary pin (Sol P2): ordinary eager listings do not pay the 24-byte inherited-deadline wrapper weight,
     * so a listing within 24 bytes of {@code listingMaxEntryBytes} is admitted and repeat reads hit with 0 LISTs.
     */
    public void testOrdinaryListingWithinShallowOverheadAdmittedAndHits() throws Exception {
        Settings smallCache = Settings.builder().put("esql.external.cache.enabled", true).put("esql.external.cache.size", "8kb").build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(smallCache)) {
            long maxEntry = service.listingMaxEntryBytes();
            StoragePath path = StoragePath.of("s3://bucket/boundary/a.csv");
            String pattern = "s3://bucket/boundary/*.csv";
            long baseBytes = GlobExpander.compactedListingOf(List.of(new StorageEntry(path, 10, Instant.EPOCH)), pattern, HIVE_ON)
                .estimatedBytes();
            long boundaryBytes = maxEntry & ~1L;
            assertTrue(
                "boundary bytes must be within 24B of maxEntry",
                maxEntry - boundaryBytes < ExternalSourceCacheService.LISTING_ENTRY_SHALLOW_BYTES
            );
            int padChars = Math.toIntExact((boundaryBytes - baseBytes) / Character.BYTES);
            StoragePath paddedPath = StoragePath.of("s3://bucket/boundary/a" + "p".repeat(padChars) + ".csv");
            FileList boundaryList = GlobExpander.compactedListingOf(
                List.of(new StorageEntry(paddedPath, 10, Instant.EPOCH)),
                pattern,
                HIVE_ON
            );
            assertEquals(boundaryBytes, boundaryList.estimatedBytes());

            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/boundary/*.csv", "ep1", "", Map.of(), "unbounded");
            AtomicInteger loaderCalls = new AtomicInteger();
            assertSame(boundaryList, service.getOrComputeListing(key, k -> {
                loaderCalls.incrementAndGet();
                return boundaryList;
            }));
            assertEquals(1, loaderCalls.get());
            assertEquals(boundaryBytes, service.usageStats().get("listing_cache.weight_bytes"));
            assertSame(boundaryList, service.getOrComputeListing(key, k -> {
                loaderCalls.incrementAndGet();
                return boundaryList;
            }));
            assertEquals("repeat read must hit without invoking loader", 1, loaderCalls.get());
        }
    }

    /**
     * Explicit deadline presence pin (Sol P3): when the head starts at {@code Long.MAX_VALUE - listingTtlNanos},
     * the prefix carries {@code Long.MAX_VALUE} as a real deadline, promotes, and expires at {@code Long.MAX_VALUE}.
     */
    public void testMaxLongRealDeadlinePromotesAndExpiresAtDeadline() {
        long ttlNanos = TimeUnit.SECONDS.toNanos(10);
        AtomicLong clockNanos = new AtomicLong(Long.MAX_VALUE - ttlNanos);
        Settings settings = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.listing.ttl", "10s")
            .build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings, clockNanos::get)) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/max-long/*.csv", "ep1", "", Map.of(), "unbounded");
            StorageEntry e1 = new StorageEntry(StoragePath.of("s3://bucket/max-long/a.csv"), 10, Instant.EPOCH);
            StorageEntry e2 = new StorageEntry(StoragePath.of("s3://bucket/max-long/b.csv"), 10, Instant.EPOCH);
            long chain = service.publishPrefixListingIfLonger(key, List.of(e1), "t1", 1, service.captureListingGeneration(key));
            assertTrue(chain > 0);
            assertEquals(Long.MAX_VALUE, service.getPrefixListingIfPresent(key).expiresAtNanos());

            clockNanos.set(Long.MAX_VALUE - ttlNanos / 2L);
            assertTrue(
                service.promotePrefixToCompleteListing(
                    key,
                    "t1",
                    List.of(e2),
                    chain,
                    2L,
                    100,
                    100,
                    entries -> GlobExpander.compactedListingOf(entries, "s3://bucket/max-long/*.csv", HIVE_ON)
                )
            );
            clockNanos.set(Long.MAX_VALUE - 1L);
            assertNotNull(service.getListingIfPresent(key));
            clockNanos.set(Long.MAX_VALUE);
            assertNull("promoted entry with Long.MAX_VALUE deadline must expire at Long.MAX_VALUE", service.getListingIfPresent(key));
        }
    }

    /**
     * Listener completion pin (Contrarian P3 #1): when the caller's {@code onResponse} throws,
     * {@code getOrComputeListingAsync} must not route that failure back into the caller's {@code onFailure}.
     */
    public void testAsyncListingCallerOnResponseThrowsCompletesOnce() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/throw-resp/*.csv", "ep1", "", Map.of(), "unbounded");
            FileList list = testCompactFileList();
            AtomicReference<ActionListener<FileList>> loaderCb = new AtomicReference<>();
            AtomicInteger onResponseCalls = new AtomicInteger();
            AtomicInteger onFailureCalls = new AtomicInteger();

            service.getOrComputeListingAsync(key, loaderCb::set, new ActionListener<>() {
                @Override
                public void onResponse(FileList files) {
                    onResponseCalls.incrementAndGet();
                    throw new RuntimeException("caller onResponse failed");
                }

                @Override
                public void onFailure(Exception e) {
                    onFailureCalls.incrementAndGet();
                }
            });
            try {
                loaderCb.get().onResponse(list);
            } catch (RuntimeException | AssertionError ignored) {
                // safeMap rethrows caller onResponse failures (and asserts under -ea) without calling onFailure.
            }
            assertEquals(1, onResponseCalls.get());
            assertEquals("throwing caller onResponse must not call onFailure", 0, onFailureCalls.get());
        }
    }

    /**
     * Near-deadline floor pin (Contrarian P3 #3): multi-page promotion is skipped when remaining chain TTL is
     * below {@code listingTtlNanos / 4} and promoted when at or above that floor.
     */
    public void testPromotePrefixNearDeadlineFloorSkippedAndOutsidePromoted() {
        long ttlNanos = TimeUnit.SECONDS.toNanos(10);
        long floorNanos = ttlNanos / 4L;
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings settings = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.listing.ttl", "10s")
            .build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings, clockNanos::get)) {
            StorageEntry e1 = new StorageEntry(StoragePath.of("s3://bucket/floor/a.csv"), 10, Instant.EPOCH);
            StorageEntry e2 = new StorageEntry(StoragePath.of("s3://bucket/floor/b.csv"), 10, Instant.EPOCH);
            Function<List<StorageEntry>, FileList> compactor = entries -> GlobExpander.compactedListingOf(
                entries,
                "s3://bucket/floor/*.csv",
                HIVE_ON
            );

            ListingCacheKey insideKey = ListingCacheKey.build("s3", "bucket", "/floor-in/*.csv", "ep1", "", Map.of(), "unbounded");
            long insideChain = service.publishPrefixListingIfLonger(
                insideKey,
                List.of(e1),
                "t1",
                1,
                service.captureListingGeneration(insideKey)
            );
            clockNanos.set(ttlNanos - floorNanos + 1L);
            assertFalse(
                "promotion inside listingTtlNanos/4 floor must be skipped",
                service.promotePrefixToCompleteListing(insideKey, "t1", List.of(e2), insideChain, 2L, 100, 100, compactor)
            );
            assertNull(service.getListingIfPresent(insideKey));
            assertNotNull(service.getPrefixListingIfPresent(insideKey));

            clockNanos.set(0L);
            ListingCacheKey outsideKey = ListingCacheKey.build("s3", "bucket", "/floor-out/*.csv", "ep1", "", Map.of(), "unbounded");
            long outsideChain = service.publishPrefixListingIfLonger(
                outsideKey,
                List.of(e1),
                "t1",
                1,
                service.captureListingGeneration(outsideKey)
            );
            clockNanos.set(ttlNanos - floorNanos);
            assertTrue(
                "promotion at listingTtlNanos/4 floor must succeed",
                service.promotePrefixToCompleteListing(outsideKey, "t1", List.of(e2), outsideChain, 2L, 100, 100, compactor)
            );
            assertNotNull(service.getListingIfPresent(outsideKey));
            assertNull(service.getPrefixListingIfPresent(outsideKey));

            // Compaction/wait consuming remaining TTL past the floor must still skip publication inside runIfNoFlight.
            clockNanos.set(0L);
            ListingCacheKey driftedKey = ListingCacheKey.build("s3", "bucket", "/floor-drift/*.csv", "ep1", "", Map.of(), "unbounded");
            long driftedChain = service.publishPrefixListingIfLonger(
                driftedKey,
                List.of(e1),
                "t1",
                1,
                service.captureListingGeneration(driftedKey)
            );
            clockNanos.set(floorNanos); // 7.5s remaining at entry
            assertFalse(
                "promotion whose remaining TTL drops below floor during compaction must be skipped",
                service.promotePrefixToCompleteListing(driftedKey, "t1", List.of(e2), driftedChain, 2L, 100, 100, entries -> {
                    clockNanos.set(ttlNanos - 1L);
                    return compactor.apply(entries);
                })
            );
            assertNull("drifted entry must not be published", service.getListingIfPresent(driftedKey));
            assertNotNull("prefix must remain when drifted promotion skips", service.getPrefixListingIfPresent(driftedKey));
        }
    }

    /**
     * A caller that becomes leader just after the previous leader finished takes the cache from the re-check, and must still
     * complete the in-flight entry it registered: a caller that subscribed to it in the meantime would otherwise wait forever.
     * The window is a few instructions wide, so this is a probabilistic stress test: it has not been seen to fail without
     * the fix, and the resolver's concurrent-listing test is what exposed the race.
     */
    public void testAsyncListingNeverStrandsAFollowerOfARacedLeader() throws Exception {
        int threads = 8;
        int rounds = 2000;
        FileList result = testCompactFileList();
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            for (int round = 0; round < rounds; round++) {
                ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/" + round + "/*.parquet", "", "", Map.of(), "");
                CyclicBarrier aligned = new CyclicBarrier(threads);
                List<PlainActionFuture<FileList>> futures = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    PlainActionFuture<FileList> future = new PlainActionFuture<>();
                    futures.add(future);
                    executor.execute(() -> {
                        try {
                            aligned.await(30, TimeUnit.SECONDS);
                        } catch (Exception e) {
                            future.onFailure(e);
                            return;
                        }
                        service.getOrComputeListingAsync(key, l -> l.onResponse(result), future);
                    });
                }
                for (PlainActionFuture<FileList> future : futures) {
                    assertSame(result, future.actionGet(30, TimeUnit.SECONDS));
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /** A cancelled leader fails only itself: the follower re-runs the listing instead of inheriting the cancellation. */
    public void testAsyncListingFollowerRetriesWhenLeaderIsCancelled() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
            AtomicReference<ActionListener<FileList>> leaderCompletion = new AtomicReference<>();
            AtomicInteger followerComputeCalls = new AtomicInteger();
            PlainActionFuture<FileList> leader = new PlainActionFuture<>();
            PlainActionFuture<FileList> follower = new PlainActionFuture<>();
            FileList followerResult = testCompactFileList();

            service.getOrComputeListingAsync(key, leaderCompletion::set, leader);
            service.getOrComputeListingAsync(key, l -> {
                followerComputeCalls.incrementAndGet();
                l.onResponse(followerResult);
            }, follower);
            assertFalse(follower.isDone());

            leaderCompletion.get().onFailure(new TaskCancelledException("leader cancelled"));

            expectThrows(TaskCancelledException.class, leader::actionGet);
            assertSame(followerResult, follower.actionGet());
            assertEquals(1, followerComputeCalls.get());
        }
    }

    private static void burnCpu(long nanos) {
        long start = ThreadCpuTimer.currentNanos();
        while (ThreadCpuTimer.elapsedNanos(start) < nanos) {
            Thread.onSpinWait();
        }
    }

    /**
     * CPU a follower burns in the metering tests. Large relative to the leader's own cold-path CPU (exception stack trace, class
     * init), which can reach tens of ms on slow CI, so a burn leaked onto the leader stays distinguishable from noise.
     */
    private static final long FOLLOWER_BURN_NANOS = TimeUnit.MILLISECONDS.toNanos(250);

    /**
     * The leader's thread completes a coalesced follower, so the follower's continuation must be metered for the
     * follower's own query rather than counted in the leader's planning CPU.
     */
    public void testAsyncListingFollowerContinuationIsMeteredForTheFollower() throws Exception {
        assumeTrue("thread CPU time unsupported", ThreadCpuTimer.currentNanos() >= 0);
        long burnNanos = FOLLOWER_BURN_NANOS;
        PlanningCpuTracker leaderCpu = new PlanningCpuTracker();
        PlanningCpuTracker followerCpu = new PlanningCpuTracker();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
            AtomicReference<ActionListener<FileList>> leaderCompletion = new AtomicReference<>();
            AtomicBoolean meteredForFollower = new AtomicBoolean();
            PlainActionFuture<FileList> follower = new PlainActionFuture<>();

            leaderCpu.meteredCpu(() -> service.getOrComputeListingAsync(key, leaderCompletion::set, ActionListener.noop()));
            followerCpu.meteredCpu(
                () -> service.getOrComputeListingAsync(key, l -> fail("follower must not compute"), ActionListener.wrap(listing -> {
                    meteredForFollower.set(followerCpu.isMeteringCurrentThread() && leaderCpu.isMeteringCurrentThread() == false);
                    burnCpu(burnNanos);
                    follower.onResponse(listing);
                }, follower::onFailure))
            );
            long leaderBefore = leaderCpu.cpuNanos();
            long followerBefore = followerCpu.cpuNanos();

            FileList result = testCompactFileList();
            leaderCpu.meteredCpu(() -> leaderCompletion.get().onResponse(result));

            assertSame(result, follower.actionGet());
            assertTrue("the follower's continuation must run in its own measurement", meteredForFollower.get());
            assertThat(followerCpu.cpuNanos() - followerBefore, greaterThanOrEqualTo(burnNanos));
            assertThat(leaderCpu.cpuNanos() - leaderBefore, lessThan(burnNanos));
        }
    }

    /**
     * A follower whose leader is cancelled computes the listing itself, on the leader's thread. That listing is the
     * follower's planning CPU, not the cancelled leader's.
     */
    public void testAsyncListingFollowerRetryIsMeteredForTheFollower() throws Exception {
        assumeTrue("thread CPU time unsupported", ThreadCpuTimer.currentNanos() >= 0);
        long burnNanos = FOLLOWER_BURN_NANOS;
        PlanningCpuTracker leaderCpu = new PlanningCpuTracker();
        PlanningCpuTracker followerCpu = new PlanningCpuTracker();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
            AtomicReference<ActionListener<FileList>> leaderCompletion = new AtomicReference<>();
            AtomicBoolean meteredForFollower = new AtomicBoolean();
            PlainActionFuture<FileList> follower = new PlainActionFuture<>();
            FileList followerResult = testCompactFileList();

            leaderCpu.meteredCpu(() -> service.getOrComputeListingAsync(key, leaderCompletion::set, ActionListener.noop()));
            followerCpu.meteredCpu(() -> service.getOrComputeListingAsync(key, l -> {
                meteredForFollower.set(followerCpu.isMeteringCurrentThread() && leaderCpu.isMeteringCurrentThread() == false);
                burnCpu(burnNanos);
                l.onResponse(followerResult);
            }, follower));
            long leaderBefore = leaderCpu.cpuNanos();
            long followerBefore = followerCpu.cpuNanos();

            leaderCpu.meteredCpu(() -> leaderCompletion.get().onFailure(new TaskCancelledException("leader cancelled")));

            assertSame(followerResult, follower.actionGet());
            assertTrue("the follower's retry must run in its own measurement", meteredForFollower.get());
            assertThat(followerCpu.cpuNanos() - followerBefore, greaterThanOrEqualTo(burnNanos));
            assertThat(leaderCpu.cpuNanos() - leaderBefore, lessThan(burnNanos));
        }
    }

    /** A non-cancellation failure reaches the follower unchanged, and is neither cached nor left in flight. */
    public void testAsyncListingFailureIsSharedButNotCachedOrLeaked() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
            AtomicReference<ActionListener<FileList>> leaderCompletion = new AtomicReference<>();
            PlainActionFuture<FileList> leader = new PlainActionFuture<>();
            PlainActionFuture<FileList> follower = new PlainActionFuture<>();
            service.getOrComputeListingAsync(key, leaderCompletion::set, leader);
            service.getOrComputeListingAsync(key, l -> fail("follower must not compute"), follower);

            leaderCompletion.get().onFailure(new IllegalStateException("boom"));
            assertEquals("boom", expectThrows(IllegalStateException.class, leader::actionGet).getMessage());
            assertEquals("boom", expectThrows(IllegalStateException.class, follower::actionGet).getMessage());

            // A later caller becomes a fresh leader: nothing was cached and no in-flight entry leaked.
            FileList fresh = testCompactFileList();
            PlainActionFuture<FileList> next = new PlainActionFuture<>();
            service.getOrComputeListingAsync(key, l -> l.onResponse(fresh), next);
            assertSame(fresh, next.actionGet());
        }
    }

    /** A compute that throws synchronously must fail its listener and release the key for the next caller. */
    public void testAsyncListingSynchronousThrowDoesNotLeakInFlightEntry() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
            PlainActionFuture<FileList> first = new PlainActionFuture<>();
            service.getOrComputeListingAsync(key, l -> { throw new IllegalStateException("sync boom"); }, first);
            expectThrows(IllegalStateException.class, first::actionGet);

            FileList fresh = testCompactFileList();
            PlainActionFuture<FileList> second = new PlainActionFuture<>();
            service.getOrComputeListingAsync(key, l -> l.onResponse(fresh), second);
            assertSame(fresh, second.actionGet());
        }
    }

    /** Async follower retrying after leader cancellation when cache was disabled must bypass caching and flight registration. */
    public void testAsyncFollowerRetryAfterSetEnabledFalseDoesNotPublishOrRegisterFlight() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
            AtomicReference<ActionListener<FileList>> leaderCompletion = new AtomicReference<>();
            AtomicInteger followerComputeCalls = new AtomicInteger();
            PlainActionFuture<FileList> leader = new PlainActionFuture<>();
            PlainActionFuture<FileList> follower = new PlainActionFuture<>();
            FileList followerResult = testCompactFileList();

            service.getOrComputeListingAsync(key, leaderCompletion::set, leader);
            service.getOrComputeListingAsync(key, l -> {
                followerComputeCalls.incrementAndGet();
                l.onResponse(followerResult);
            }, follower);
            assertFalse(follower.isDone());

            service.setEnabled(false);
            leaderCompletion.get().onFailure(new TaskCancelledException("leader cancelled"));

            expectThrows(TaskCancelledException.class, leader::actionGet);
            assertSame(followerResult, follower.actionGet());
            assertEquals(1, followerComputeCalls.get());
            assertNull("disabled cache must not publish retry result", service.listingCache().getIfCompleted(key));
            assertEquals(0, service.usageStats().get("listing_cache.count"));
        }
    }

    /** Sync follower retrying after leader failure when cache was disabled must bypass caching and flight registration. */
    public void testSyncFollowerRetryAfterSetEnabledFalseDoesNotPublishOrRegisterFlight() throws Exception {
        for (boolean cancelFailure : new boolean[] { true, false }) {
            ExecutorService exec = Executors.newFixedThreadPool(2);
            try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
                ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
                CountDownLatch leaderParked = new CountDownLatch(1);
                CountDownLatch releaseLeader = new CountDownLatch(1);
                CountDownLatch firstCancelledPoll = new CountDownLatch(1);
                AtomicReference<Thread> followerThread = new AtomicReference<>();
                AtomicInteger followerCalls = new AtomicInteger();
                FileList followerResult = testCompactFileList();

                Future<FileList> leader = exec.submit(() -> service.getOrComputeListing(key, k -> {
                    leaderParked.countDown();
                    assertTrue(releaseLeader.await(10, TimeUnit.SECONDS));
                    if (cancelFailure) {
                        throw new TaskCancelledException("leader cancelled");
                    }
                    throw new IOException("transient leader io failure");
                }));
                assertTrue(leaderParked.await(10, TimeUnit.SECONDS));

                Future<FileList> follower = exec.submit(() -> {
                    followerThread.set(Thread.currentThread());
                    return service.getOrComputeListing(key, k -> {
                        followerCalls.incrementAndGet();
                        return followerResult;
                    }, () -> {
                        firstCancelledPoll.countDown();
                        return false;
                    });
                });
                assertTrue(firstCancelledPoll.await(10, TimeUnit.SECONDS));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (followerThread.get() == null || followerThread.get().getState() != Thread.State.TIMED_WAITING) {
                    assertTrue("follower did not enter get(50ms)", System.nanoTime() < deadline);
                    Thread.onSpinWait();
                }

                service.setEnabled(false);
                releaseLeader.countDown();

                ExecutionException leaderEx = expectThrows(ExecutionException.class, () -> leader.get(10, TimeUnit.SECONDS));
                assertTrue(
                    cancelFailure ? leaderEx.getCause() instanceof TaskCancelledException : leaderEx.getCause() instanceof IOException
                );
                assertSame(followerResult, follower.get(10, TimeUnit.SECONDS));
                assertEquals(1, followerCalls.get());
                assertNull("disabled cache must not publish retry result", service.listingCache().getIfCompleted(key));
                assertEquals(0, service.usageStats().get("listing_cache.count"));
            } finally {
                exec.shutdownNow();
            }
        }
    }

    /**
     * The default size itself, which nothing anchored. The slice assertions below restate the carve's own
     * fractions, so they stay green whatever the default is - and the figure exists in exactly one place, the
     * deprecated key's literal, because the new key resolves through it as a fallback. Give the new key its own
     * default and the fallback chain silently stops governing.
     * <p>
     * The percentages, not this default, are what keep a slice from shrinking against the pre-split carve: a
     * cluster that pins {@code esql.external.cache.size} never reads a default at all. This pins the default so
     * the headroom the raise bought is deliberate rather than incidental, and so reverting it is a visible
     * change rather than a silent one.
     */
    public void testCacheSizeDefaultIsHalfAPercentOfHeapAndResolvesThroughTheOldKey() {
        ByteSizeValue expected = MemorySizeValue.parseBytesSizeValueOrHeapRatio("0.5%", ExternalSourceCacheSettings.CACHE_SIZE.getKey());
        assertEquals(expected, ExternalSourceCacheSettings.CACHE_SIZE.get(Settings.EMPTY));
        assertEquals(
            "the new key has no literal default of its own - it resolves through the deprecated one",
            expected,
            ExternalSourceCacheSettings.CACHE_SIZE_OLD.get(Settings.EMPTY)
        );

        Settings pinned = Settings.builder().put(ExternalSourceCacheSettings.CACHE_SIZE.getKey(), "100mb").build();
        assertEquals(ByteSizeValue.ofMb(100), ExternalSourceCacheSettings.CACHE_SIZE.get(pinned));
    }

    /**
     * The schema slice against a PINNED size, which is the configuration the default cannot compensate. Its
     * fraction is main's, so the ceiling {@code SchemaFanOutAdmission#tryAdmit} sizes a whole glob against is
     * the same byte figure it was before the split, for an operator who set the size by hand.
     */
    public void testAPinnedCacheSizeKeepsTheSchemaSliceItHadBeforeTheSplit() throws Exception {
        long pinned = ByteSizeValue.ofMb(100).getBytes();
        Settings settings = Settings.builder()
            .put("esql.external.cache.size", pinned + "b")
            .put("esql.external.cache.enabled", true)
            .build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings)) {
            Map<String, Object> stats = service.usageStats();
            assertEquals("the pinned total is honoured verbatim", pinned, ((Number) stats.get("max_total_bytes")).longValue());
            assertEquals(
                "a fifth, which is what the cache allocated before the statistics store existed",
                pinned / 5,
                ((Number) stats.get("schema_budget_bytes")).longValue()
            );
        }
    }

    public void testListingTtlDefaultIsFiveMinutesAndNewKeyWins() {
        assertEquals(TimeValue.timeValueMinutes(5), ExternalSourceCacheSettings.LISTING_TTL.get(Settings.EMPTY));
        assertEquals(TimeValue.timeValueMinutes(5), ExternalSourceCacheSettings.LISTING_TTL_OLD.get(Settings.EMPTY));

        Settings oldSpelling = Settings.builder().put(ExternalSourceCacheSettings.LISTING_TTL_OLD.getKey(), "45s").build();
        assertEquals(TimeValue.timeValueSeconds(45), ExternalSourceCacheSettings.LISTING_TTL.get(oldSpelling));

        Settings newKeyWins = Settings.builder()
            .put(ExternalSourceCacheSettings.LISTING_TTL_OLD.getKey(), "45s")
            .put(ExternalSourceCacheSettings.LISTING_TTL.getKey(), "2m")
            .build();
        assertEquals(TimeValue.timeValueMinutes(2), ExternalSourceCacheSettings.LISTING_TTL.get(newKeyWins));
        assertSettingDeprecationsAndWarnings(new Setting<?>[] { ExternalSourceCacheSettings.LISTING_TTL_OLD });
    }

    /**
     * Startup log and slice budgets. Schema keeps main's fifth and statistics takes 15% carved from listing, split by
     * kind of fact: schema records and the measurements taken against them have separate slices, so a
     * divergent-heavy listing filling one cannot evict the other. The listing slice is what remains after those
     * and the dataset-aggregate slice.
     */
    public void testDefaultListingTtlLoggedAndCacheWeightsUnchanged() {
        Settings settings = Settings.builder().put("esql.external.cache.size", "10mb").put("esql.external.cache.enabled", true).build();
        MockLog.assertThatLogger(() -> {
            try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings)) {
                Map<String, Object> stats = service.usageStats();
                long total = (long) stats.get("max_total_bytes");
                long schema = (long) stats.get("schema_budget_bytes");
                long statistics = (long) stats.get("statistics_budget_bytes");
                assertEquals(ByteSizeValue.ofMb(10).getBytes(), total);
                // Schema keeps the FRACTION main gave it, not merely the bytes that fraction happened to yield at
                // the default size - a cluster that pins esql.external.cache.size never sees the default, so a
                // carve compensated by raising it would have cut that cluster's schema slice and, with it, the
                // ceiling SchemaFanOutAdmission#tryAdmit sizes a whole glob against. Statistics comes from
                // listing instead.
                assertEquals("the schema slice keeps the FRACTION it had before the split", total / 5, schema);
                assertEquals("statistics is carved from listing, not from schema", total * 3 / 20, statistics);
                // A harvested _stats.* map outweighs the schema it was measured against, so per FILE the
                // measurements are the heavier fact - but the slice is smaller, because schema's fraction is
                // fixed by what main gave it and the new consumer is funded from listing.
                assertThat("statistics is the smaller slice, funded from listing", schema, greaterThan(statistics));
            }
        },
            ExternalSourceCacheService.class,
            new MockLog.SeenEventExpectation(
                "listing ttl",
                ExternalSourceCacheService.class.getCanonicalName(),
                Level.INFO,
                "listingTTL=[5m]"
            )
        );
    }

    /** Concurrent misses for one listing key coalesce; the longer TTL relies on that single loader call. */
    public void testListingComputeIfAbsentCoalesces() throws Exception {
        ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings());
        ExecutorService exec = Executors.newFixedThreadPool(10);
        try {
            AtomicInteger loaderCalls = new AtomicInteger();
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
            int threadCount = 10;
            CountDownLatch entered = new CountDownLatch(threadCount);
            CountDownLatch release = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threadCount; i++) {
                futures.add(exec.submit(() -> {
                    entered.countDown();
                    assertTrue(release.await(30, TimeUnit.SECONDS));
                    return service.getOrComputeListing(key, k -> {
                        loaderCalls.incrementAndGet();
                        Thread.sleep(50);
                        return testCompactFileList();
                    });
                }));
            }
            assertTrue(entered.await(30, TimeUnit.SECONDS));
            release.countDown();
            for (Future<?> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
            assertEquals(1, loaderCalls.get());
        } finally {
            exec.shutdownNow();
            service.close();
        }
    }

    public void testDifferentCredentialsSeparateListingEntries() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            AtomicInteger loaderCalls = new AtomicInteger();

            // The provider reports what its declared secrets identify; this key no longer scans the config for
            // credential names. Derived rather than handed two literals, so it fails if the derivation stops
            // distinguishing them.
            String userA = Configured.secretIdentityOf(Map.of("access_key", "userA"), Set.of("access_key"));
            String userB = Configured.secretIdentityOf(Map.of("access_key", "userB"), Set.of("access_key"));
            assertNotEquals("two credentials must not derive one secret identity", userA, userB);
            ListingCacheKey key1 = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", userA, Map.of(), "");
            ListingCacheKey key2 = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", userB, Map.of(), "");
            assertNotEquals(key1, key2);

            service.getOrComputeListing(key1, k -> {
                loaderCalls.incrementAndGet();
                return testCompactFileList();
            });
            service.getOrComputeListing(key2, k -> {
                loaderCalls.incrementAndGet();
                return testCompactFileList();
            });
            assertEquals(2, loaderCalls.get());
        }
    }

    public void testDifferentEndpointSeparateEntries() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            AtomicInteger loaderCalls = new AtomicInteger();

            // Two providers reporting that they address different stores. The endpoint is no longer read out of
            // the config by this key; the provider says what identifies what it lists.
            ListingCacheKey key1 = ListingCacheKey.build(
                "s3",
                "bucket",
                "/data/*.parquet",
                Configured.identityOf(Map.of("endpoint", "us-east-1.amazonaws.com"), Set.of("endpoint")),
                "",
                Map.of(),
                ""
            );
            ListingCacheKey key2 = ListingCacheKey.build(
                "s3",
                "bucket",
                "/data/*.parquet",
                Configured.identityOf(Map.of("endpoint", "eu-west-1.amazonaws.com"), Set.of("endpoint")),
                "",
                Map.of(),
                ""
            );
            assertNotEquals(key1, key2);

            service.getOrComputeListing(key1, k -> {
                loaderCalls.incrementAndGet();
                return testCompactFileList();
            });
            service.getOrComputeListing(key2, k -> {
                loaderCalls.incrementAndGet();
                return testCompactFileList();
            });
            assertEquals(2, loaderCalls.get());
        }
    }

    public void testDifferentListingDiscriminatorSeparatesEntries() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            AtomicInteger loaderCalls = new AtomicInteger();

            // Same scheme/bucket/glob/credentials — the only difference is the filter that narrowed each listing.
            // Uses the real discriminator so a change to its encoding that broke isolation would fail here too.
            String glob = "s3://bucket/data/year=*/*.parquet";
            var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
                "year",
                PartitionFilterHintExtractor.Operator.EQUALS,
                List.of(2024)
            );
            ListingCacheKey filtered = ListingCacheKey.build(
                "s3",
                "bucket",
                "/data/year=*/*.parquet",
                "",
                "",
                Map.of(),
                GlobExpander.listingCacheDiscriminator(glob, List.of(hint), HIVE_ON)
            );
            ListingCacheKey unfiltered = ListingCacheKey.build(
                "s3",
                "bucket",
                "/data/year=*/*.parquet",
                "",
                "",
                Map.of(),
                GlobExpander.listingCacheDiscriminator(glob, null, HIVE_ON)
            );
            assertNotEquals(filtered, unfiltered);

            service.getOrComputeListing(filtered, k -> {
                loaderCalls.incrementAndGet();
                return testCompactFileList();
            });
            service.getOrComputeListing(unfiltered, k -> {
                loaderCalls.incrementAndGet();
                return testCompactFileList();
            });
            assertEquals("a differently-filtered listing must not be served from the unfiltered entry", 2, loaderCalls.get());
        }
    }

    public void testSameListingDiscriminatorSharesEntry() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            AtomicInteger loaderCalls = new AtomicInteger();

            String discriminator = GlobExpander.listingCacheDiscriminator("s3://bucket/data/*.parquet", null, HIVE_ON);
            ListingCacheKey key1 = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), discriminator);
            ListingCacheKey key2 = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), discriminator);
            assertEquals(key1, key2);

            service.getOrComputeListing(key1, k -> {
                loaderCalls.incrementAndGet();
                return testCompactFileList();
            });
            service.getOrComputeListing(key2, k -> {
                loaderCalls.incrementAndGet();
                return testCompactFileList();
            });
            assertEquals("identical discriminators share one entry", 1, loaderCalls.get());
        }
    }

    /**
     * A filter's {@code IN}-list is unbounded, and the cache weighs only the value, so the discriminator is hashed
     * into the key rather than stored raw. The key stays fixed-width however large the filter is, while still
     * separating two different large filters and sharing one entry for identical ones.
     */
    public void testLargeDiscriminatorIsHashedNotStoredRaw() throws Exception {
        StringBuilder longIn = new StringBuilder("s3://bucket/data/year={");
        for (int i = 0; i < 5000; i++) {
            if (i > 0) {
                longIn.append(',');
            }
            longIn.append(2000 + i);
        }
        String bigGlobA = longIn.append("}/*.parquet").toString();
        String bigGlobB = bigGlobA.replace("year={2000", "year={1999");
        assertThat("the discriminator string this test hashes is genuinely large", bigGlobA.length(), greaterThan(20000));

        ListingCacheKey a1 = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), bigGlobA);
        ListingCacheKey a2 = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), bigGlobA);
        ListingCacheKey b = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), bigGlobB);

        assertEquals("identical large discriminators hash equal", a1, a2);
        assertNotEquals("different large discriminators do not collide", a1, b);

        // Gate the hashing itself: the key must hold the SHA-256-truncated digest of the discriminator, not the
        // raw string. Recompute the expected digest independently — this fails if build() ever stored the string.
        long[] expected = ListingCacheKey.sha256Truncated(bigGlobA);
        assertEquals("key stores the SHA-256 digest (high 64 bits)", expected[0], a1.listingDiscriminatorH1());
        assertEquals("key stores the SHA-256 digest (low 64 bits)", expected[1], a1.listingDiscriminatorH2());
    }

    public void testDisabledBypassesCache() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            service.setEnabled(false);
            AtomicInteger loaderCalls = new AtomicInteger();
            SchemaCacheKey key = SchemaCacheKey.build(
                "s3://bucket/file.parquet",
                1000L,
                TestDatasetIdentities.identity(".parquet", "", Map.of()),
                false
            );

            service.getOrComputeSchema(key, k -> {
                loaderCalls.incrementAndGet();
                return testSchemaEntry();
            });
            service.getOrComputeSchema(key, k -> {
                loaderCalls.incrementAndGet();
                return testSchemaEntry();
            });
            assertEquals(2, loaderCalls.get());
        }
    }

    public void testClearAllEmptiesBothCaches() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            SchemaCacheKey sKey = SchemaCacheKey.build(
                "s3://bucket/file.parquet",
                1000L,
                TestDatasetIdentities.identity(".parquet", "", Map.of()),
                false
            );
            service.getOrComputeSchema(sKey, k -> testSchemaEntry());

            ListingCacheKey lKey = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
            service.getOrComputeListing(lKey, k -> testCompactFileList());

            Map<String, Object> stats = service.usageStats();
            assertEquals(1, stats.get("schema_cache.count"));
            assertEquals(1, stats.get("listing_cache.count"));

            service.clearAll();

            stats = service.usageStats();
            assertEquals(0, stats.get("schema_cache.count"));
            assertEquals(0, stats.get("listing_cache.count"));
        }
    }

    public void testToggleOffClearsEntries() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            SchemaCacheKey key = SchemaCacheKey.build(
                "s3://bucket/file.parquet",
                1000L,
                TestDatasetIdentities.identity(".parquet", "", Map.of()),
                false
            );
            service.getOrComputeSchema(key, k -> testSchemaEntry());
            assertEquals(1, service.usageStats().get("schema_cache.count"));

            service.setEnabled(false);
            assertEquals(0, service.usageStats().get("schema_cache.count"));

            service.setEnabled(true);
            assertTrue(service.isEnabled());
        }
    }

    public void testLoaderExceptionPropagated() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            SchemaCacheKey key = SchemaCacheKey.build(
                "s3://bucket/file.parquet",
                1000L,
                TestDatasetIdentities.identity(".parquet", "", Map.of()),
                false
            );

            expectThrows(Exception.class, () -> service.getOrComputeSchema(key, k -> { throw new RuntimeException("test error"); }));

            AtomicInteger calls = new AtomicInteger();
            service.getOrComputeSchema(key, k -> {
                calls.incrementAndGet();
                return testSchemaEntry();
            });
            assertEquals(1, calls.get());
        }
    }

    public void testComputeIfAbsentCoalescing() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            AtomicInteger loaderCalls = new AtomicInteger();
            SchemaCacheKey key = SchemaCacheKey.build(
                "s3://bucket/file.parquet",
                1000L,
                TestDatasetIdentities.identity(".parquet", "", Map.of()),
                false
            );

            int threadCount = 10;
            CountDownLatch startLatch = new CountDownLatch(1);
            CountDownLatch doneLatch = new CountDownLatch(threadCount);
            ExecutorService exec = Executors.newFixedThreadPool(threadCount);

            for (int i = 0; i < threadCount; i++) {
                exec.submit(() -> {
                    try {
                        startLatch.await();
                        service.getOrComputeSchema(key, k -> {
                            loaderCalls.incrementAndGet();
                            Thread.sleep(50);
                            return testSchemaEntry();
                        });
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    } finally {
                        doneLatch.countDown();
                    }
                });
            }
            startLatch.countDown();
            doneLatch.await();
            exec.shutdown();

            assertEquals(1, loaderCalls.get());
        }
    }

    /**
     * Concurrent misses for one key coalesce into a single loader call even when that load fails, and the
     * failure is not retained — a later resolve may load successfully.
     */
        public void testFailedSchemaLoadCoalescesAndIsNotRetained() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            AtomicInteger loaderCalls = new AtomicInteger();
            SchemaCacheKey key = SchemaCacheKey.build(
                "s3://bucket/fail.parquet",
                1000L,
                TestDatasetIdentities.identity(".parquet", "", Map.of()),
                false
            );
            RuntimeException boom = new RuntimeException("schema load failed");

            int threadCount = 8;
            CountDownLatch leaderEntered = new CountDownLatch(1);
            CountDownLatch releaseFailure = new CountDownLatch(1);
            CountDownLatch doneLatch = new CountDownLatch(threadCount);
            ExecutorService exec = Executors.newFixedThreadPool(threadCount);
            List<Thread> workerThreads = new java.util.concurrent.CopyOnWriteArrayList<>();
            List<Throwable> unexpected = new java.util.concurrent.CopyOnWriteArrayList<>();

            try {
                for (int i = 0; i < threadCount; i++) {
                    exec.submit(() -> {
                        workerThreads.add(Thread.currentThread());
                        try {
                            service.getOrComputeSchema(key, k -> {
                                loaderCalls.incrementAndGet();
                                leaderEntered.countDown();
                                assertTrue(releaseFailure.await(30, TimeUnit.SECONDS));
                                throw boom;
                            });
                            unexpected.add(new AssertionError("expected loader failure"));
                        } catch (Exception e) {
                            if (e != boom) {
                                unexpected.add(e);
                            }
                        } finally {
                            doneLatch.countDown();
                        }
                    });
                }

                assertTrue(leaderEntered.await(30, TimeUnit.SECONDS));
                assertBusy(() -> {
                    assertEquals(threadCount, workerThreads.size());
                    long waitingCount = workerThreads.stream()
                        .filter(t -> t.getState() == Thread.State.WAITING || t.getState() == Thread.State.TIMED_WAITING)
                        .count();
                    assertEquals("all threads must be inside the loader or waiting on the coalesced flight", threadCount, waitingCount);
                });

                releaseFailure.countDown();
                assertTrue(doneLatch.await(30, TimeUnit.SECONDS));
            } finally {
                exec.shutdownNow();
            }

            assertTrue("unexpected outcomes: " + unexpected, unexpected.isEmpty());
            assertEquals("failed loads must still coalesce to one loader call", 1, loaderCalls.get());
            assertEquals("a failed load must not be retained in the schema cache", 0, service.usageStats().get("schema_cache.count"));

            SchemaCacheEntry recovered = service.getOrComputeSchema(key, k -> testSchemaEntry());
            assertNotNull(recovered);
            assertEquals(1, service.usageStats().get("schema_cache.count"));
        }
    }


    public void testUsageStatsReportsCorrectly() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            Map<String, Object> stats = service.usageStats();
            assertEquals(true, stats.get("enabled"));
            assertEquals(0, stats.get("schema_cache.count"));
            assertEquals(0, stats.get("listing_cache.count"));

            SchemaCacheKey key = SchemaCacheKey.build(
                "s3://bucket/file.parquet",
                1000L,
                TestDatasetIdentities.identity(".parquet", "", Map.of()),
                false
            );
            service.getOrComputeSchema(key, k -> testSchemaEntry());
            service.getOrComputeSchema(key, k -> testSchemaEntry());

            stats = service.usageStats();
            assertEquals(1, stats.get("schema_cache.count"));
        }
    }

    public void testFileMetadataHitMiss() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            AtomicInteger loaderCalls = new AtomicInteger();
            FileMetadataCacheKey key = new FileMetadataCacheKey("s3://bucket/data/file.parquet", "");

            FileMetadata meta1 = service.getOrComputeFileMetadata(key, k -> {
                loaderCalls.incrementAndGet();
                return new FileMetadata(4096L, 1000L);
            });
            assertEquals(4096L, meta1.length());
            assertEquals(1000L, meta1.mtimeMillis());
            assertEquals(1, loaderCalls.get());

            FileMetadata meta2 = service.getOrComputeFileMetadata(key, k -> {
                loaderCalls.incrementAndGet();
                return new FileMetadata(9999L, 2000L);
            });
            assertSame(meta1, meta2);
            assertEquals("warm hit must not invoke the loader", 1, loaderCalls.get());

            Map<String, Object> stats = service.usageStats();
            assertEquals(1, stats.get("file_metadata_cache.count"));
            assertEquals(1L, stats.get("file_metadata_cache.misses"));
            assertEquals(1L, stats.get("file_metadata_cache.hits"));
        }
    }

    public void testFileMetadataDisabledBypassesCache() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            service.setEnabled(false);
            AtomicInteger loaderCalls = new AtomicInteger();
            FileMetadataCacheKey key = new FileMetadataCacheKey("s3://bucket/data/file.parquet", "");

            service.getOrComputeFileMetadata(key, k -> {
                loaderCalls.incrementAndGet();
                return new FileMetadata(1L, 1L);
            });
            service.getOrComputeFileMetadata(key, k -> {
                loaderCalls.incrementAndGet();
                return new FileMetadata(1L, 1L);
            });
            assertEquals("disabled cache calls the loader every time", 2, loaderCalls.get());
            assertEquals(0, service.usageStats().get("file_metadata_cache.count"));
        }
    }

    public void testFileMetadataDifferentEndpointSeparateEntries() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            AtomicInteger loaderCalls = new AtomicInteger();
            // Two providers that say they address different objects. The endpoint is no longer read out of the
            // config here: the provider reports what identifies what it reads, and this key carries that.
            FileMetadataCacheKey key1 = new FileMetadataCacheKey(
                "s3://bucket/data/file.parquet",
                Configured.identityOf(Map.of("endpoint", "us-east-1.amazonaws.com"), Set.of("endpoint"))
            );
            FileMetadataCacheKey key2 = new FileMetadataCacheKey(
                "s3://bucket/data/file.parquet",
                Configured.identityOf(Map.of("endpoint", "eu-west-1.amazonaws.com"), Set.of("endpoint"))
            );
            assertNotEquals(key1, key2);

            service.getOrComputeFileMetadata(key1, k -> {
                loaderCalls.incrementAndGet();
                return new FileMetadata(1L, 1L);
            });
            service.getOrComputeFileMetadata(key2, k -> {
                loaderCalls.incrementAndGet();
                return new FileMetadata(2L, 2L);
            });
            assertEquals(2, loaderCalls.get());
        }
    }

    public void testFileMetadataCredentialIndependentKey() {
        // Still shared across users, and derived rather than asserted: a storage identity names only the fields
        // its configuration declares non-secret, so two principals differing in a credential report the SAME
        // identity and share the entry. Handing both sides one literal would assert nothing.
        String identityA = Configured.identityOf(Map.of("access_key", "userA", "endpoint", "e"), Set.of("endpoint"));
        String identityB = Configured.identityOf(Map.of("access_key", "userB", "endpoint", "e"), Set.of("endpoint"));
        assertEquals("a credential must not reach a storage identity", identityA, identityB);

        FileMetadataCacheKey withCredA = new FileMetadataCacheKey("s3://bucket/data/file.parquet", identityA);
        FileMetadataCacheKey withCredB = new FileMetadataCacheKey("s3://bucket/data/file.parquet", identityB);
        assertEquals(withCredA, withCredB);
    }

    public void testClearAllEmptiesFileMetadataCache() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            FileMetadataCacheKey key = new FileMetadataCacheKey("s3://bucket/data/file.parquet", "");
            service.getOrComputeFileMetadata(key, k -> new FileMetadata(1L, 1L));
            assertEquals(1, service.usageStats().get("file_metadata_cache.count"));

            service.clearAll();
            assertEquals(0, service.usageStats().get("file_metadata_cache.count"));
        }
    }

    public void testUsageStatsExposesFileMetadataCacheKeys() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            Map<String, Object> stats = service.usageStats();
            assertTrue(stats.containsKey("file_metadata_cache.count"));
            assertTrue(stats.containsKey("file_metadata_cache.hits"));
            assertTrue(stats.containsKey("file_metadata_cache.misses"));
            assertTrue(stats.containsKey("file_metadata_cache.evictions"));
            assertEquals(0, stats.get("file_metadata_cache.count"));
            assertEquals(0L, stats.get("file_metadata_cache.hits"));
            assertEquals(0L, stats.get("file_metadata_cache.misses"));
            assertEquals(0L, stats.get("file_metadata_cache.evictions"));
        }
    }

    public void testListingCacheStoresHiveFileList() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/data/*" + "*/*.parquet", "", "", Map.of(), "");
            FileList listing = service.getOrComputeListing(key, k -> testCompactHiveFileList());
            assertNotNull(listing.partitionMetadata());
            assertFalse(listing.partitionMetadata().isEmpty());
            assertEquals(12, listing.fileCount());
        }
    }

    public void testDictionaryFileListRoundTrip() {
        FileList raw = testGenericFileList();
        FileList compact = GlobExpander.compact(raw, "s3://bucket/data/");
        assertNotNull(compact);
        assertEquals(raw.fileCount(), compact.fileCount());
        for (int i = 0; i < raw.fileCount(); i++) {
            assertEquals(raw.path(i), compact.path(i));
            assertEquals(raw.size(i), compact.size(i));
            assertEquals(raw.lastModifiedMillis(i), compact.lastModifiedMillis(i));
        }
        assertTrue(compact.estimatedBytes() > 0);
        assertTrue(compact.estimatedBytes() < raw.estimatedBytes());
    }

    public void testHiveFileListRoundTrip() {
        FileList raw = testHiveGenericFileList();
        FileList compact = GlobExpander.compact(raw, "s3://bucket/data/");
        assertNotNull(compact);
        assertEquals(raw.fileCount(), compact.fileCount());
        for (int i = 0; i < raw.fileCount(); i++) {
            assertEquals("Path mismatch at index " + i, raw.path(i), compact.path(i));
            assertEquals(raw.size(i), compact.size(i));
            assertEquals(raw.lastModifiedMillis(i), compact.lastModifiedMillis(i));
        }
        assertTrue(compact.estimatedBytes() > 0);
    }

    public void testReconcileSourceStatsDiscriminatesOnConfigFingerprint() throws Exception {
        // Two queries over the SAME file under different WITH options produce two distinct
        // SchemaCacheEntry records that share (path, mtime) but differ on formatConfig. Each
        // carries its own CONFIG_FINGERPRINT_KEY in safeMetadata. A stats contribution from a
        // scan under one config must enrich ONLY that config's entry, never cross-pollinate the
        // sibling — otherwise the second interpretation serves a row count it never produced.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/file.csv";
            long mtime = 1000L;
            // The two records are separated by what the reader reports about its own configuration, which is where
            // that answer now comes from — the key no longer derives it from a list of setting names.
            SchemaCacheKey keyHeader = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", Configured.identityOf(Map.of("header_row", true), Set.of("header_row")), Map.of()),
                false
            );
            SchemaCacheKey keyNoHeader = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", Configured.identityOf(Map.of("header_row", false), Set.of("header_row")), Map.of()),
                false
            );
            assertNotEquals("two reader configurations must address two records", keyHeader, keyNoHeader);

            List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false));
            service.getOrComputeSchema(
                keyHeader,
                k -> SchemaCacheEntry.from(schema, "csv", path, Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp-header"), Map.of())
            );
            service.getOrComputeSchema(
                keyNoHeader,
                k -> SchemaCacheEntry.from(schema, "csv", path, Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp-noheader"), Map.of())
            );

            Map<String, Object> stats = new LinkedHashMap<>();
            stats.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            stats.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp-header");
            stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 42L);
            service.reconcileSourceStats(Map.of(path, stats));

            SchemaCacheEntry enriched = warm(service, keyHeader);
            assertEquals(42L, enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));

            SchemaCacheEntry untouched = warm(service, keyNoHeader);
            assertFalse(untouched.safeMetadata().containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    public void testForeignConfiguredStripeDeltaDoesNotEnrich() throws Exception {
        // Stripe state is an accumulating per-entry cover, so a delta from another read cannot contribute even its
        // row count without mixing two reads into one fold. Stricter than the whole-file path, deliberately.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/a.ndjson";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".ndjson", "", Map.of("format", "ndjson")),
                false
            );
            List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false));
            service.getOrComputeSchema(
                key,
                k -> SchemaCacheEntry.from(
                    schema,
                    "ndjson",
                    path,
                    Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp", ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-own"),
                    Map.of()
                )
            );

            Map<String, Object> foreignFragment = stripeFragment(mtime, "fp", 30L, 100L, 0, 0, 100, true, true, false);
            foreignFragment.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-foreign");
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(foreignFragment)));

            SchemaCacheEntry entry = warm(service, key);
            assertNull(
                "a stripe delta from another read must not enter this entry's cover",
                entry.safeMetadata().get(ExternalStats.STRIPE_ENTRY_PREFIX + "0")
            );
        }
    }

    /**
     * The stripe rail's half of the cross-store case. An unstamped contribution (an older node) names a path, an mtime,
     * a format config and a read config — never which store it was read from — so two entries that differ only in the
     * identity they were derived under are both matches, and a stripe delta from one store would otherwise be folded into the other's
     * cover. That is worse on this rail than on the whole-file one: the cover accumulates, so a foreign fragment can
     * complete a span and make a partial read answer as a whole one.
     * <p>
     * Distinct from {@link #testForeignConfiguredStripeDeltaDoesNotEnrich}: there the read configs differ and the
     * read-shape gate rejects the delta. Here they agree, and only refusing an unattributable match stops it.
     */
    public void testStripeDeltaFromAnotherStoreEntersNeitherCover() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false));
            // Same path, mtime, format config and read config; the stores differ, which is the only thing a
            // contribution cannot report.
            SchemaCacheKey storeA = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".ndjson", "endpoint=a", Map.of("format", "ndjson")),
                false
            );
            SchemaCacheKey storeB = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".ndjson", "endpoint=b", Map.of("format", "ndjson")),
                false
            );
            assertNotEquals("the two stores must address different entries, or this test proves nothing", storeA, storeB);
            for (SchemaCacheKey key : List.of(storeA, storeB)) {
                service.getOrComputeSchema(
                    key,
                    k -> SchemaCacheEntry.from(
                        schema,
                        "ndjson",
                        path,
                        Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp", ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-own"),
                        Map.of()
                    )
                );
            }

            Map<String, Object> fragment = stripeFragment(mtime, "fp", 30L, 100L, 0, 0, 100, true, true, false);
            fragment.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-own");
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(fragment)));

            for (SchemaCacheKey key : List.of(storeA, storeB)) {
                SchemaCacheEntry entry = warm(service, key);
                assertNull(
                    "an unattributable stripe delta must enter no cover, including the one it may have come from",
                    entry.safeMetadata().get(ExternalStats.STRIPE_ENTRY_PREFIX + "0")
                );
            }
        }
    }

    /**
     * Competing reads in one reconcile: two stores serving one path at one mtime under one format config. Stamped with
     * their source, each harvest enriches only its own store's record, where an unstamped one enriches neither (see
     * {@link #testStripeDeltaFromAnotherStoreEntersNeitherCover}).
     */
    public void testStampedContributionsFromTwoStoresEnrichOnlyTheirOwnRecords() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            SchemaCacheKey storeA = storeKey(path, mtime, null, "endpoint=a");
            SchemaCacheKey storeB = storeKey(path, mtime, null, "endpoint=b");
            seedSchemaCache(service, storeA, path, "fp");
            seedSchemaCache(service, storeB, path, "fp");

            boolean stripes = randomBoolean();
            Map<String, Object> fromA = stamped(stripes ? eofStripe(mtime, 10L) : wholeFileStats(mtime, "fp", 10L), "endpoint=a", null);
            Map<String, Object> fromB = stamped(stripes ? eofStripe(mtime, 20L) : wholeFileStats(mtime, "fp", 20L), "endpoint=b", null);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(fromA, fromB)));

            assertEquals(10L, warm(service, storeA).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals(20L, warm(service, storeB).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /** A source that names no cached record enriches nothing, even when path, mtime and config match. */
    public void testContributionFromAnUncachedSourceEnrichesNothing() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            SchemaCacheKey storeA = storeKey(path, mtime, null, "endpoint=a");
            seedSchemaCache(service, storeA, path, "fp");

            service.reconcileSourceStatsFromContributions(
                Map.of(path, List.of(stamped(wholeFileStats(mtime, "fp", 10L), "endpoint=c", null)))
            );

            assertNull(warm(service, storeA).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /**
     * Competing reads in one reconcile: one store, one path, one mtime, two object versions (a rewrite within the
     * mtime's granularity). Each version's harvest lands on its own record; unstamped they would disagree on the row
     * count and neither would be filed.
     */
    public void testStampedContributionsOfTwoObjectVersionsEnrichOnlyTheirOwnRecords() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            SchemaCacheKey v1 = storeKey(path, mtime, "v1", "endpoint=a");
            SchemaCacheKey v2 = storeKey(path, mtime, "v2", "endpoint=a");
            seedSchemaCache(service, v1, path, "fp");
            seedSchemaCache(service, v2, path, "fp");

            boolean stripes = randomBoolean();
            Map<String, Object> atV1 = stamped(stripes ? eofStripe(mtime, 10L) : wholeFileStats(mtime, "fp", 10L), "endpoint=a", "v1");
            Map<String, Object> atV2 = stamped(stripes ? eofStripe(mtime, 20L) : wholeFileStats(mtime, "fp", 20L), "endpoint=a", "v2");
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(atV1, atV2)));

            assertEquals(10L, warm(service, v1).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals(20L, warm(service, v2).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /** A record of another version is not enriched, while one with no version known keeps matching on the mtime. */
    public void testContributionOfAnotherObjectVersionDoesNotEnrich() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            SchemaCacheKey v1 = storeKey(path, mtime, "v1", "endpoint=a");
            seedSchemaCache(service, v1, path, "fp");

            service.reconcileSourceStatsFromContributions(
                Map.of(path, List.of(stamped(wholeFileStats(mtime, "fp", 20L), "endpoint=a", "v2")))
            );
            assertNull(warm(service, v1).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));

            SchemaCacheKey unversioned = storeKey("s3://bucket/data/b.ndjson", mtime, null, "endpoint=a");
            seedSchemaCache(service, unversioned, unversioned.location(), "fp");
            service.reconcileSourceStatsFromContributions(
                Map.of(unversioned.location(), List.of(stamped(wholeFileStats(mtime, "fp", 30L), "endpoint=a", "v2")))
            );
            assertEquals(30L, warm(service, unversioned).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /**
     * A fragment whose node saw no version joins its source's only known version, so one stripe cover is not split in
     * two by the read that could not see it.
     */
    public void testUnversionedFragmentJoinsItsSourcesVersion() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            SchemaCacheKey v1 = storeKey(path, mtime, "v1", "endpoint=a");
            seedSchemaCache(service, v1, path, "fp");

            Map<String, Object> head = stamped(stripeFragment(mtime, "fp", 4L, 100L, 0, 0, 50, true, false, false), "endpoint=a", "v1");
            Map<String, Object> tail = stamped(stripeFragment(mtime, "fp", 6L, 100L, 0, 50, 100, false, true, true), "endpoint=a", null);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(head, tail)));

            assertEquals(10L, warm(service, v1).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /**
     * A contribution with no version, from a source that read two versions, would match both versions' records: it is
     * dropped, and each version keeps its own count.
     */
    public void testUnversionedContributionOfASourceThatReadTwoVersionsIsDropped() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            SchemaCacheKey v1 = storeKey(path, mtime, "v1", "endpoint=a");
            SchemaCacheKey v2 = storeKey(path, mtime, "v2", "endpoint=a");
            seedSchemaCache(service, v1, path, "fp");
            seedSchemaCache(service, v2, path, "fp");

            List<Map<String, Object>> contributions = new ArrayList<>(
                List.of(
                    stamped(wholeFileStats(mtime, "fp", 10L), "endpoint=a", "v1"),
                    stamped(wholeFileStats(mtime, "fp", 20L), "endpoint=a", "v2"),
                    stamped(wholeFileStats(mtime, "fp", 99L), "endpoint=a", null)
                )
            );
            Collections.shuffle(contributions, random());
            service.reconcileSourceStatsFromContributions(Map.of(path, contributions));

            assertEquals(10L, warm(service, v1).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals(20L, warm(service, v2).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /**
     * In a mixed cluster an older node stamps nothing. Beside one stamped group its contribution joins that group, so a
     * cover split across old and new nodes still completes; beside several it could belong to any, and is dropped.
     */
    public void testUnstampedContributionJoinsTheOnlyStampedGroupAndIsDroppedBesideSeveral() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            long mtime = 1000L;
            String single = "s3://bucket/data/a.ndjson";
            SchemaCacheKey onlyA = storeKey(single, mtime, null, "endpoint=a");
            seedSchemaCache(service, onlyA, single, "fp");
            Map<String, Object> head = stamped(stripeFragment(mtime, "fp", 4L, 100L, 0, 0, 50, true, false, false), "endpoint=a", null);
            Map<String, Object> tail = stripeFragment(mtime, "fp", 6L, 100L, 0, 50, 100, false, true, true);
            service.reconcileSourceStatsFromContributions(Map.of(single, List.of(head, tail)));
            assertEquals(10L, warm(service, onlyA).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));

            // Two groups of one store: the participants agree, so only dropping it keeps it off both records.
            String shared = "s3://bucket/data/b.ndjson";
            SchemaCacheKey v1 = storeKey(shared, mtime, "v1", "endpoint=a");
            SchemaCacheKey v2 = storeKey(shared, mtime, "v2", "endpoint=a");
            seedSchemaCache(service, v1, shared, "fp");
            seedSchemaCache(service, v2, shared, "fp");
            service.reconcileSourceStatsFromContributions(
                Map.of(
                    shared,
                    List.of(
                        stamped(wholeFileStats(mtime, "fp", 10L), "endpoint=a", "v1"),
                        stamped(wholeFileStats(mtime, "fp", 20L), "endpoint=a", "v2"),
                        wholeFileStats(mtime, "fp", 99L)
                    )
                )
            );
            assertEquals(10L, warm(service, v1).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals(20L, warm(service, v2).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /** A dataset promise sums what its own source measured, not what another store serving the same paths did. */
    public void testDatasetAggregateSumsItsOwnSourcesCounts() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "s3://bucket/data/a.csv";
            String pathB = "s3://bucket/data/b.csv";
            long mtime = 1000L;
            DatasetAggregateKey key = DatasetAggregateKey.of(
                "s3://bucket/data/*.csv",
                new FileSetFingerprint(111, 222),
                TestDatasetIdentities.identity("csv", "endpoint=a", Map.of())
            );
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, mtime, pathB, mtime),
                2,
                "fp",
                Map.of(),
                Map.of(),
                "csv",
                "s3://bucket/data/*.csv"
            );

            List<Map<String, Object>> a = new ArrayList<>(
                List.of(
                    stamped(wholeFileStats(mtime, "fp", 99L), "endpoint=b", null),
                    stamped(wholeFileStats(mtime, "fp", 10L), "endpoint=a", null)
                )
            );
            Collections.shuffle(a, random());
            service.reconcileSourceStatsFromContributions(
                Map.of(pathA, a, pathB, List.of(stamped(wholeFileStats(mtime, "fp", 20L), "endpoint=a", null)))
            );

            Map<String, Object> aggregate = service.getDatasetAggregate(key);
            assertNotNull(aggregate);
            assertEquals(30L, ((Number) aggregate.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
        }
    }

    /**
     * An unstamped harvest beside one stamped group may come from another store: joined to that group, it still meets the
     * cross-store check, so it enriches neither of two stores' records.
     */
    public void testUnstampedHarvestBesideOneStampedGroupKeepsTheCrossStoreCheck() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            SchemaCacheKey storeA = storeKey(path, mtime, null, "endpoint=a");
            SchemaCacheKey storeB = storeKey(path, mtime, null, "endpoint=b");
            seedSchemaCache(service, storeA, path, "fp");
            seedSchemaCache(service, storeB, path, "fp");

            Map<String, Object> fromA = stamped(stripeFragment(mtime, "fp", 4L, 100L, 0, 0, 50, true, false, false), "endpoint=a", null);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(fromA, wholeFileStats(mtime, "fp", 20L))));

            assertNull(warm(service, storeA).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertNull(warm(service, storeB).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /**
     * A stripe cover split across a new node reading store A and an older one must not complete onto store B's record
     * when A's own has been evicted: the stamped part names A, so a record of another store is never a match.
     */
    public void testMixedCoverBoundToItsStampedSourceDoesNotEnrichAnotherStore() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            SchemaCacheKey storeB = storeKey(path, mtime, null, "endpoint=b");
            seedSchemaCache(service, storeB, path, "fp");

            Map<String, Object> head = stamped(stripeFragment(mtime, "fp", 4L, 100L, 0, 0, 50, true, false, false), "endpoint=a", null);
            Map<String, Object> tail = stripeFragment(mtime, "fp", 6L, 100L, 0, 50, 100, false, true, true);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(head, tail)));

            assertNull(warm(service, storeB).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /** A stripe cover stamped in part by store A's node is not store B's, whatever the unstamped part is. */
    public void testMixedHarvestBoundToAnotherSourceDoesNotFulfillADatasetAggregate() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.csv";
            String other = "s3://bucket/data/b.csv";
            long mtime = 1000L;
            DatasetAggregateKey key = DatasetAggregateKey.of(
                "s3://bucket/data/*.csv",
                new FileSetFingerprint(111, 222),
                TestDatasetIdentities.identity("csv", "endpoint=b", Map.of())
            );
            service.registerPendingDatasetAggregate(
                key,
                Map.of(path, mtime, other, mtime),
                2,
                "fp",
                Map.of(),
                Map.of(),
                "csv",
                "s3://bucket/data/*.csv"
            );
            Map<String, Object> fromB = stamped(wholeFileStats(mtime, "fp", 5L), "endpoint=b", null);

            Map<String, Object> head = stamped(stripeFragment(mtime, "fp", 4L, 100L, 0, 0, 50, true, false, false), "endpoint=a", null);
            Map<String, Object> tail = stripeFragment(mtime, "fp", 6L, 100L, 0, 50, 100, false, true, true);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(head, tail), other, List.of(fromB)));
            assertNull(service.getDatasetAggregate(key));

            // The promise stands: B's own harvest of the path fulfills it.
            service.reconcileSourceStatsFromContributions(
                Map.of(path, List.of(stamped(wholeFileStats(mtime, "fp", 20L), "endpoint=b", null)), other, List.of(fromB))
            );
            assertEquals(25L, ((Number) service.getDatasetAggregate(key).get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
        }
    }

    /** Several versions of one source cannot all claim a record that knows no version: it is left unenriched. */
    public void testRewrittenSourceDoesNotEnrichAnUnversionedRecord() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            SchemaCacheKey unversioned = storeKey(path, mtime, null, "endpoint=a");
            seedSchemaCache(service, unversioned, path, "fp");

            List<Map<String, Object>> contributions = new ArrayList<>(
                List.of(
                    stamped(wholeFileStats(mtime, "fp", 10L), "endpoint=a", "v1"),
                    stamped(wholeFileStats(mtime, "fp", 20L), "endpoint=a", "v2")
                )
            );
            Collections.shuffle(contributions, random());
            service.reconcileSourceStatsFromContributions(Map.of(path, contributions));

            assertNull(warm(service, unversioned).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /**
     * A dataset promise with no listed version cannot tell which of two versions its source read is the listed one, so it
     * is left unfulfilled, even when only one of them was read whole.
     */
    public void testDatasetAggregateIsNotFulfilledFromTwoVersionsOfOnePath() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "s3://bucket/data/a.csv";
            String pathB = "s3://bucket/data/b.csv";
            long mtime = 1000L;
            DatasetAggregateKey key = DatasetAggregateKey.of(
                "s3://bucket/data/*.csv",
                new FileSetFingerprint(111, 222),
                TestDatasetIdentities.identity("csv", "endpoint=a", Map.of())
            );
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, mtime, pathB, mtime),
                2,
                "fp",
                Map.of(),
                Map.of(),
                "csv",
                "s3://bucket/data/*.csv"
            );

            List<Map<String, Object>> a = new ArrayList<>(
                List.of(
                    stamped(wholeFileStats(mtime, "fp", 10L), "endpoint=a", "v1"),
                    stamped(
                        randomBoolean()
                            ? wholeFileStats(mtime, "fp", 20L)
                            : stripeFragment(mtime, "fp", 4L, 100L, 0, 0, 50, true, false, false),
                        "endpoint=a",
                        "v2"
                    )
                )
            );
            Collections.shuffle(a, random());
            service.reconcileSourceStatsFromContributions(
                Map.of(pathA, a, pathB, List.of(stamped(wholeFileStats(mtime, "fp", 5L), "endpoint=a", "v1")))
            );

            assertNull(service.getDatasetAggregate(key));
        }
    }

    /** A poison marker from a node that stamps nothing cannot be attributed, so it discards every source's harvest. */
    public void testUnstampedPoisonDiscardsEveryGroup() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            SchemaCacheKey storeA = storeKey(path, mtime, null, "endpoint=a");
            seedSchemaCache(service, storeA, path, "fp");

            Map<String, Object> poison = new LinkedHashMap<>();
            poison.put(ExternalStats.CHUNK_HAD_ERRORS_KEY, Boolean.TRUE);
            Map<String, Object> stampedPoison = stamped(new LinkedHashMap<>(poison), "endpoint=b", null);
            Map<String, Object> fromA = stamped(wholeFileStats(mtime, "fp", 10L), "endpoint=a", null);

            // Another source's poison leaves this source's harvest alone; an unattributable one does not.
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(fromA, stampedPoison)));
            assertEquals(10L, warm(service, storeA).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));

            SchemaCacheKey other = storeKey("s3://bucket/data/b.ndjson", mtime, null, "endpoint=a");
            seedSchemaCache(service, other, other.location(), "fp");
            service.reconcileSourceStatsFromContributions(
                Map.of(other.location(), List.of(stamped(wholeFileStats(mtime, "fp", 10L), "endpoint=a", null), poison))
            );
            assertNull(warm(service, other).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /** An unstamped harvest might come from a source that was poisoned, so it is discarded with that source's. */
    public void testUnstampedHarvestBesideAPoisonedSourceIsDiscarded() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            SchemaCacheKey storeA = storeKey(path, mtime, null, "endpoint=a");
            seedSchemaCache(service, storeA, path, "fp");

            Map<String, Object> poison = new LinkedHashMap<>();
            poison.put(ExternalStats.CHUNK_HAD_ERRORS_KEY, Boolean.TRUE);
            List<Map<String, Object>> contributions = new ArrayList<>(
                List.of(
                    stamped(wholeFileStats(mtime, "fp", 10L), "endpoint=a", "v1"),
                    stamped(wholeFileStats(mtime, "fp", 20L), "endpoint=a", "v2"),
                    stamped(poison, "endpoint=a", null),
                    wholeFileStats(mtime, "fp", 30L)
                )
            );
            Collections.shuffle(contributions, random());
            service.reconcileSourceStatsFromContributions(Map.of(path, contributions));

            assertNull(warm(service, storeA).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /**
     * An unstamped harvest beside a stamped v1 stripe of store A may be store B's harvest of v2. B's record is of another
     * version, but still in reach, so neither record is enriched. With no other store in reach, the stamped part's
     * version still picks the record.
     */
    public void testMixedHarvestDoesNotEnrichAcrossStoresAndVersions() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            SchemaCacheKey storeA = storeKey(path, mtime, "v1", "endpoint=a");
            SchemaCacheKey storeB = storeKey(path, mtime, "v2", "endpoint=b");
            seedSchemaCache(service, storeA, path, "fp");
            seedSchemaCache(service, storeB, path, "fp");

            Map<String, Object> head = stamped(stripeFragment(mtime, "fp", 4L, 100L, 0, 0, 50, true, false, false), "endpoint=a", "v1");
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(head, wholeFileStats(mtime, "fp", 20L))));
            assertNull(warm(service, storeA).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertNull(warm(service, storeB).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));

            String single = "s3://bucket/data/b.ndjson";
            SchemaCacheKey v1 = storeKey(single, mtime, "v1", "endpoint=a");
            SchemaCacheKey v2 = storeKey(single, mtime, "v2", "endpoint=a");
            seedSchemaCache(service, v1, single, "fp");
            seedSchemaCache(service, v2, single, "fp");
            Map<String, Object> tail = stripeFragment(mtime, "fp", 6L, 100L, 0, 50, 100, false, true, true);
            service.reconcileSourceStatsFromContributions(Map.of(single, List.of(head, tail)));
            assertEquals(10L, warm(service, v1).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertNull(warm(service, v2).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /**
     * A rewrite that keeps the mtime and size keeps the file set's key, so only the listed versions tell the files apart:
     * a scan of v2 does not fulfill a promise listed at v1, and one that read both picks v1's counts.
     */
    public void testDatasetAggregateIsFulfilledOnlyByTheListedVersions() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "s3://bucket/data/a.csv";
            String pathB = "s3://bucket/data/b.csv";
            long mtime = 1000L;
            DatasetAggregateKey key = DatasetAggregateKey.of(
                "s3://bucket/data/*.csv",
                new FileSetFingerprint(111, 222),
                TestDatasetIdentities.identity("csv", "endpoint=a", Map.of())
            );
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, mtime, pathB, mtime),
                2,
                "fp",
                Map.of(),
                Map.of(pathA, "v1", pathB, "v1"),
                "csv",
                "s3://bucket/data/*.csv"
            );

            service.reconcileSourceStatsFromContributions(
                Map.of(
                    pathA,
                    List.of(stamped(wholeFileStats(mtime, "fp", 20L), "endpoint=a", "v2")),
                    pathB,
                    List.of(stamped(wholeFileStats(mtime, "fp", 50L), "endpoint=a", "v2"))
                )
            );
            assertNull(service.getDatasetAggregate(key));

            List<Map<String, Object>> a = new ArrayList<>(
                List.of(
                    stamped(wholeFileStats(mtime, "fp", 10L), "endpoint=a", "v1"),
                    stamped(wholeFileStats(mtime, "fp", 20L), "endpoint=a", "v2")
                )
            );
            Collections.shuffle(a, random());
            service.reconcileSourceStatsFromContributions(
                Map.of(pathA, a, pathB, List.of(stamped(wholeFileStats(mtime, "fp", 5L), "endpoint=a", "v1")))
            );
            assertEquals(15L, ((Number) service.getDatasetAggregate(key).get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
        }
    }

    /**
     * Complementary stripes of two versions, committed by separate reconciles, do not complete a record that knows no
     * version: the second version restarts the cover, which its own stripes then complete.
     */
    public void testStripesOfTwoVersionsDoNotCompleteAnUnversionedRecord() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            SchemaCacheKey unversioned = storeKey(path, mtime, null, "endpoint=a");
            seedSchemaCache(service, unversioned, path, "fp");

            service.reconcileSourceStatsFromContributions(
                Map.of(path, List.of(stamped(stripeFragment(mtime, "fp", 60L, 100L, 0, 0, 100, true, true, false), "endpoint=a", "v1")))
            );
            service.reconcileSourceStatsFromContributions(
                Map.of(path, List.of(stamped(stripeFragment(mtime, "fp", 40L, 100L, 1, 100, 180, true, true, true), "endpoint=a", "v2")))
            );
            assertNull(warm(service, unversioned).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));

            service.reconcileSourceStatsFromContributions(
                Map.of(path, List.of(stamped(stripeFragment(mtime, "fp", 70L, 100L, 0, 0, 100, true, true, false), "endpoint=a", "v2")))
            );
            assertEquals(110L, warm(service, unversioned).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    private static SchemaCacheKey storeKey(String path, long mtime, @Nullable String version, String storageIdentity) {
        return SchemaCacheKey.build(path, mtime, version, TestDatasetIdentities.identity(".ndjson", storageIdentity, Map.of()), false);
    }

    /** {@code raw} as a data node reading through {@code storageIdentity} stamps it; see {@link TestDatasetIdentities}. */
    private static Map<String, Object> stamped(Map<String, Object> raw, String storageIdentity, @Nullable String version) {
        raw.put(ExternalStats.SOURCE_IDENTITY_KEY, DatasetIdentity.producerOf(storageIdentity, ""));
        if (version != null) {
            raw.put(ExternalStats.OBJECT_VERSION_KEY, version);
        }
        return raw;
    }

    /** A single fragment covering the whole of a one-stripe file. */
    private static Map<String, Object> eofStripe(long mtime, long rows) {
        return stripeFragment(mtime, "fp", rows, 100L, 0, 0, 100, true, true, true);
    }

    /**
     * The complement of {@link #testStripeDeltaFromAnotherStoreEntersNeitherCover}, and the case that keeps the
     * reconcile's refusal narrow enough to be useful.
     * <p>
     * That refusal exists because a contribution reports which path, mtime and format config it came from and
     * never which entry it belongs to, so two entries derived under different PARTICIPANTS cannot be told apart.
     * It must not widen beyond that. Two datasets over one file differing only in their stored definition version
     * is an ordinary state, and so is one file reachable under two credential sets - and if those refuse each
     * other then NEITHER is ever enriched, because the schema store has no clock to clear them. That is not a cold
     * read each: it is a warm path that stays dead for as long as both entries live.
     */
    public void testEntriesDifferingOnlyOutsideTheParticipantsAreBothEnriched() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.ndjson";
            long mtime = 1000L;
            List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false));
            // Same participants throughout — only the definition version and the credential digest differ, and
            // neither of those was inside the compared value before the three components became one identity.
            SchemaCacheKey versionOne = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".ndjson", "endpoint=a", Map.of("format", "ndjson", "_definition_version", "v1")),
                false
            );
            SchemaCacheKey versionTwo = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".ndjson", "endpoint=a", Map.of("format", "ndjson", "_definition_version", "v2")),
                false
            );
            SchemaCacheKey otherCredential = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".ndjson", "endpoint=a", "digest-of-another-secret", Map.of("format", "ndjson")),
                false
            );
            List<SchemaCacheKey> keys = List.of(versionOne, versionTwo, otherCredential);
            assertEquals("the three must be distinct addresses, or this test proves nothing", 3, Set.copyOf(keys).size());

            for (SchemaCacheKey key : keys) {
                service.getOrComputeSchema(
                    key,
                    k -> SchemaCacheEntry.from(
                        schema,
                        "ndjson",
                        path,
                        Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp", ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-own"),
                        Map.of()
                    )
                );
            }

            Map<String, Object> fragment = stripeFragment(mtime, "fp", 30L, 100L, 0, 0, 100, true, true, false);
            fragment.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-own");
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(fragment)));

            for (SchemaCacheKey key : keys) {
                SchemaCacheEntry entry = warm(service, key);
                assertNotNull(
                    "entries that agree on their participants must all be enriched; refusing them all leaves the warm "
                        + "path dead with no clock to clear it",
                    entry.safeMetadata().get(ExternalStats.STRIPE_ENTRY_PREFIX + "0")
                );
            }
        }
    }

    public void testStripeFoldKeepsTheReadConfigurationOnTheFoldedResult() throws Exception {
        // The stripe merge keeps only recognised _stats.* keys, so the identity is re-attached by hand afterwards.
        // Drop that and every stripe-rail count arrives configuration-less — which is invisible at the entry (it
        // already carries its own) and only shows where the folded result is CONSUMED. The dataset-aggregate promise
        // is such a consumer: a configuration-less contribution no longer matches what the promise expects.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "file:///data/a.ndjson";
            String pathB = "file:///data/b.ndjson";
            long mtime = 1000L;
            seedSchemaCache(
                service,
                SchemaCacheKey.build(pathA, mtime, TestDatasetIdentities.identity(".ndjson", "", Map.of("format", "ndjson")), false),
                pathA,
                "fp"
            );
            seedSchemaCache(
                service,
                SchemaCacheKey.build(pathB, mtime, TestDatasetIdentities.identity(".ndjson", "", Map.of("format", "ndjson")), false),
                pathB,
                "fp"
            );
            DatasetAggregateKey key = datasetKey();
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, mtime, pathB, mtime),
                2,
                "fp",
                Map.of(pathA, "config-own", pathB, "config-own"),
                Map.of(),
                "ndjson",
                "file:///data/*.ndjson"
            );

            service.reconcileSourceStatsFromContributions(
                Map.of(pathA, completeCoverInTwoFragments(mtime, 15L, 25L), pathB, completeCoverInTwoFragments(mtime, 20L, 40L))
            );

            Map<String, Object> aggregate = service.getDatasetAggregate(key);
            assertNotNull("the folded stripe result must carry its read configuration through to the promise", aggregate);
            assertEquals(100L, ((Number) aggregate.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
        }
    }

    /**
     * TWO fragments covering one stripe, both stamped. Two rather than one on purpose: a single-fragment fold is a
     * map copy that carries every key through, so only a real merge exercises the re-attach — the merge keeps
     * recognised {@code _stats.*} keys and drops the rest.
     */
    private static List<Map<String, Object>> completeCoverInTwoFragments(long mtime, long firstRows, long secondRows) {
        Map<String, Object> first = stripeFragment(mtime, "fp", firstRows, 1024L, 0, 0, 40, true, false, false);
        Map<String, Object> second = stripeFragment(mtime, "fp", secondRows, 1024L, 0, 40, 100, false, true, true);
        first.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-own");
        second.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-own");
        return List.of(first, second);
    }

    public void testWholeFileMergeRefusesContributionsFromDifferentReads() throws Exception {
        // The merge keeps the FIRST contribution's identity keys and folds the others' columns into it, so two reads
        // that configured the same file differently would end with one read's column statistics wearing the other's
        // label. The stripe fold already refuses this disagreement; the whole-file path must too.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/file.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false));
            service.getOrComputeSchema(
                key,
                k -> SchemaCacheEntry.from(
                    schema,
                    "csv",
                    path,
                    Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp", ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-a"),
                    Map.of()
                )
            );

            // Same path, same mtime, same options, same row count — different reads.
            service.reconcileSourceStatsFromContributions(
                Map.of(path, List.of(wholeFileWithShape(mtime, "fp", "config-a", 100L), wholeFileWithShape(mtime, "fp", "config-b", 100L)))
            );

            SchemaCacheEntry entry = warm(service, key);
            assertFalse(
                "contributions from two different reads must not merge into one measurement",
                entry.safeMetadata().containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    public void testDatasetAggregateRefusesForeignShapedContributions() throws Exception {
        // The multi-file rail is the way around the per-file gate if it is left read-config-blind: a glob promise summing
        // per-file counts would sum counts harvested by a DIFFERENT read. Same rule as the per-file tier — the
        // shape this resolution expects for that path, or the FAIL_FAST licence, or no fold at all.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "file:///data/a.ndjson";
            String pathB = "file:///data/b.ndjson";
            long mtime = 1000L;
            DatasetAggregateKey key = datasetKey();
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, mtime, pathB, mtime),
                2,
                "fp",
                Map.of(pathA, "config-promised", pathB, "config-promised"),
                Map.of(),
                "ndjson",
                "file:///data/*.ndjson"
            );

            service.reconcileSourceStatsFromContributions(
                Map.of(
                    pathA,
                    List.of(wholeFileWithShape(mtime, "fp", "config-foreign", 40L)),
                    pathB,
                    List.of(wholeFileWithShape(mtime, "fp", "config-foreign", 60L))
                )
            );

            assertNull(
                "a promise must not be fulfilled by counts harvested under another resolved read configuration",
                service.getDatasetAggregate(key)
            );
        }
    }

    /** A whole-file contribution carrying an explicit resolved read configuration. */
    private static Map<String, Object> wholeFileWithShape(long mtime, String fingerprint, String readConfig, long rowCount) {
        Map<String, Object> raw = new LinkedHashMap<>();
        raw.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
        raw.put(ExternalStats.CONFIG_FINGERPRINT_KEY, fingerprint);
        raw.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, readConfig);
        raw.put(SourceStatisticsSerializer.STATS_ROW_COUNT, rowCount);
        return raw;
    }

    public void testReconcileDiscriminatesOnReadShape() throws Exception {
        // The defect this closes: a declared dataset and an inferred one over the SAME file under the SAME options
        // address one entry, so under a lenient error policy — where a declared coercion drops a record the inferred
        // read keeps — whichever ran first published its count and the other served it. Identity now includes how the
        // file was read, so a foreign-configured harvest may not enrich this entry at all.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/file.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false));
            service.getOrComputeSchema(
                key,
                k -> SchemaCacheEntry.from(
                    schema,
                    "csv",
                    path,
                    Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp", ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-inferred"),
                    Map.of()
                )
            );

            Map<String, Object> foreign = new LinkedHashMap<>();
            foreign.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            foreign.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
            foreign.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-declared");
            foreign.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 41L);
            // Through reconcileSourceStatsFromContributions, NOT the map-shaped reconcile: the contribution path runs
            // SourceStatsContribution.classify, which is where the identity keys were being dropped. A test entering
            // by the map bypasses the classifier and passes even when the gate is structurally inert.
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(foreign)));

            SchemaCacheEntry afterForeign = warm(service, key);
            assertFalse(
                "a read of a different shape measured different rows and must not enrich this entry",
                afterForeign.safeMetadata().containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );

            Map<String, Object> own = new LinkedHashMap<>(foreign);
            own.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-inferred");
            own.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 42L);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(own)));

            SchemaCacheEntry afterOwn = warm(service, key);
            assertEquals(
                "its own read configuration enriches normally",
                42L,
                afterOwn.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    /**
     * Two effective sample sizes for one file ({@link SchemaCacheKey#buildShared}), and the whole sample, are the same
     * read of the same object, so the data node's harvest must enrich every one of them. Were the sample size part of
     * the dataset identity, the entries would disagree on it and the cache, unable to attribute the harvest, would
     * enrich neither. Having resolved the same schema, they read the one statistics record the harvest filed.
     */
    public void testHarvestEnrichesEverySchemaSampleSizeOfAFile() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/file.csv";
            long mtime = 1000L;
            List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false));
            DatasetIdentity identity = TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv"));
            List<SchemaCacheKey> sampleSizes = List.of(
                SchemaCacheKey.build(path, mtime, identity, false),
                SchemaCacheKey.buildShared(path, mtime, identity, 400),
                SchemaCacheKey.buildShared(path, mtime, identity, 200)
            );
            for (SchemaCacheKey key : sampleSizes) {
                service.getOrComputeSchema(
                    key,
                    k -> SchemaCacheEntry.from(
                        schema,
                        "csv",
                        path,
                        Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp", ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-own"),
                        Map.of()
                    )
                );
            }

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(wholeFileWithShape(mtime, "fp", "config-own", 42L))));

            for (SchemaCacheKey key : sampleSizes) {
                assertEquals(key.toString(), 42L, warm(service, key).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            }
            assertEquals("one record for the one read, whatever depth each schema sampled", 1, service.statisticsCache().count());
        }
    }

    /**
     * Two schema records of one file that differ in depth, and resolved different schemas, put two writes on one
     * statistics address: the whole-sample record's own read, and the shared-sample record's copy of the same harvest
     * filed as harvested. The own read must win whichever record the reconcile meets first, or the raw copy keeps an
     * extremum the own read's coercion dropped as unrepresentable in the column's type.
     */
    public void testOwnReadWinsAStatisticsAddressSharedAcrossSampleDepths() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/events.ndjson";
            long mtime = 1000L;
            DatasetIdentity identity = TestDatasetIdentities.identity(".ndjson", "", Map.of("format", "ndjson"));
            SchemaCacheKey whole = SchemaCacheKey.build(path, mtime, identity, false);
            SchemaCacheKey shared = SchemaCacheKey.buildShared(path, mtime, identity, 100);
            seedStampedSchema(service, whole, path, "config-own");
            seedStampedSchema(service, shared, path, "config-shallow");

            Map<String, Object> harvest = wholeFileWithShape(mtime, "fp", "config-own", 100L);
            harvest.put(SourceStatisticsSerializer.columnMinKey("uid"), 1.0e19); // > Long.MAX, not long-representable
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(harvest)));

            Map<String, Object> filed = service.getStatistics(StatisticsKey.of(shared, "config-own"));
            assertNotNull("the harvest was filed under its read", filed);
            assertEquals(100L, filed.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertNotEquals(
                "the own read's coercion dropped the unrepresentable min; the raw copy must not restore it",
                1.0e19,
                filed.get(SourceStatisticsSerializer.columnMinKey("uid"))
            );
        }
    }

    private static void seedStampedSchema(ExternalSourceCacheService service, SchemaCacheKey key, String path, String readConfig)
        throws Exception {
        List<DatasetField> schema = List.of(datasetColumn("uid", DataType.LONG, true));
        service.getOrComputeSchema(
            key,
            k -> SchemaCacheEntry.from(
                schema,
                "ndjson",
                path,
                Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp", ExternalStats.READ_CONFIG_FINGERPRINT_KEY, readConfig),
                Map.of()
            )
        );
    }

    public void testFailFastLicensesOnlyTheRowCountAcrossShapes() throws Exception {
        // The one deliberate crossing: under FAIL_FAST a committed count is the file's physical record count, the same
        // number for every declaration, so the producer licenses it to cross. Column statistics never cross — their
        // values depend on the type the column was read at.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/file.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false));
            service.getOrComputeSchema(
                key,
                k -> SchemaCacheEntry.from(
                    schema,
                    "csv",
                    path,
                    Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp", ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-inferred"),
                    Map.of()
                )
            );

            Map<String, Object> licensed = new LinkedHashMap<>();
            licensed.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            licensed.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
            licensed.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "config-declared");
            licensed.put(ExternalStats.ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY, ExternalStats.ROW_COUNT_LICENCE);
            licensed.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 42L);
            licensed.put(SourceStatisticsSerializer.columnMinKey("id"), 7L);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(licensed)));

            SchemaCacheEntry entry = warm(service, key);
            assertEquals(
                "FAIL_FAST licenses the physical record count to cross resolved read configurations",
                42L,
                entry.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
            assertFalse(
                "a column extremum depends on the type the column was read at and must not cross",
                entry.safeMetadata().containsKey(SourceStatisticsSerializer.columnMinKey("id"))
            );
            assertEquals(
                "the entry keeps its own read configuration rather than being relabelled as the foreign one",
                "config-inferred",
                entry.safeMetadata().get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY)
            );
        }
    }

    public void testReconcileDeduplicatesDuplicateWholeFileContributions() throws Exception {
        // A whole-file read can be captured more than once for the same file in a single query
        // (e.g. a schema-probe pass plus the data scan on the non-seekable compressed path). Each
        // contribution already covers the entire file, so they must be DEDUPLICATED, not summed —
        // summing two complete reads would double COUNT(*). Only PARTIAL_CHUNK contributions, which
        // partition the file, may be summed.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv.bz2";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".bz2", "", Map.of("format", "csv")),
                false
            );
            List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false));
            service.getOrComputeSchema(
                key,
                k -> SchemaCacheEntry.from(schema, "csv", path, Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp"), Map.of())
            );

            Map<String, Object> wholeFileA = new LinkedHashMap<>();
            wholeFileA.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            wholeFileA.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
            wholeFileA.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
            Map<String, Object> wholeFileB = new LinkedHashMap<>(wholeFileA);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(wholeFileA, wholeFileB)));

            SchemaCacheEntry enriched = warm(service, key);
            assertEquals(
                "duplicate whole-file reads must dedup, not sum",
                100L,
                enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    public void testReconcileMergesColumnCoverageAcrossWholeFileContributions() throws Exception {
        // A schema-probe pass and a data scan can both publish a whole-file contribution for the
        // same file under the same pinned config. The row count is invariant between them, but the
        // probe pass typically projects fewer columns than the scan, so it tracks fewer
        // _stats.columns.* keys. First-wins-and-drop would lose the broader-coverage view; we
        // union the column-stats keys instead so the cache ends up with the strictly best
        // coverage available.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv.bz2";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".bz2", "", Map.of("format", "csv")),
                false
            );
            List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false));
            service.getOrComputeSchema(
                key,
                k -> SchemaCacheEntry.from(schema, "csv", path, Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp"), Map.of())
            );

            Map<String, Object> probe = new LinkedHashMap<>();
            probe.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            probe.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
            probe.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
            probe.put(SourceStatisticsSerializer.columnNullCountKey("id"), 0L);

            Map<String, Object> scan = new LinkedHashMap<>();
            scan.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            scan.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
            scan.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
            scan.put(SourceStatisticsSerializer.columnNullCountKey("id"), 0L);
            scan.put(SourceStatisticsSerializer.columnNullCountKey("name"), 3L);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(probe, scan)));

            SchemaCacheEntry enriched = warm(service, key);
            Map<String, Object> meta = enriched.safeMetadata();
            assertEquals(100L, meta.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals(
                "first contribution's column-stat must win when both supply it",
                0L,
                meta.get(SourceStatisticsSerializer.columnNullCountKey("id"))
            );
            assertEquals(
                "later contribution must fill in column-stats the first one didn't have",
                3L,
                meta.get(SourceStatisticsSerializer.columnNullCountKey("name"))
            );
        }
    }

    public void testReconcilePoisonDiscardsAllContributionsForFile() throws Exception {
        // CHUNK_HAD_ERRORS marker → entire file is dropped, even if WholeFile/StripeFragment
        // contributions ride alongside it. Locks the poison gate in
        // reconcileSourceStatsFromContributions: a SKIP_ROW chunk's stats can't be trusted to
        // represent the file accurately, so we throw away every contribution for this path.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            Map<String, Object> wholeFile = wholeFileStats(mtime, "fp", 100L);
            Map<String, Object> poison = new LinkedHashMap<>();
            poison.put(ExternalStats.CHUNK_HAD_ERRORS_KEY, Boolean.TRUE);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(wholeFile, poison)));

            SchemaCacheEntry untouched = warm(service, key);
            // Compare the full metadata map (not just absence of STATS_ROW_COUNT) so the test
            // catches any silent partial-merge — e.g., an mtime or fingerprint key leaking onto
            // the entry from the discarded WholeFile contribution.
            assertEquals(
                "poisoned file must leave the seeded entry untouched",
                Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp"),
                untouched.safeMetadata()
            );
        }
    }

    public void testReconcileSingleCompleteStripe() throws Exception {
        // One chunk fully covers stripe 0 to EOF: complete, marker = 0, whole-file fold = 100.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            service.reconcileSourceStatsFromContributions(
                Map.of(path, List.of(stripeFragment(mtime, "fp", 100L, 1024L, 0, 0, 100, true, true, true)))
            );

            SchemaCacheEntry enriched = warm(service, key);
            assertEquals(100L, enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            // Once the 0..K fold is complete the per-stripe bookkeeping is compacted away (it has served its
            // purpose) so the entry weight stays O(1) — see ExternalSourceCacheService#clearStripeState.
            assertNull(
                "stripe bookkeeping compacted after a complete fold",
                enriched.safeMetadata().get(ExternalStats.STRIPE_LAST_INDEX_KEY)
            );
        }
    }

    public void testReconcileStripeTiledByTwoPageFragments() throws Exception {
        // Within one chunk a stripe is split across two pages (batchSize boundary): the fragments tile
        // the stripe head-to-EOF and fold to the true count. This is the page↔stripe split inside a
        // single scan.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            service.reconcileSourceStatsFromContributions(
                Map.of(
                    path,
                    List.of(
                        stripeFragment(mtime, "fp", 40L, 1024L, 0, 0, 40, true, false, false),
                        stripeFragment(mtime, "fp", 60L, 1024L, 0, 40, 100, false, true, true)
                    )
                )
            );

            SchemaCacheEntry enriched = warm(service, key);
            assertEquals(
                "page fragments tiling a stripe must sum",
                100L,
                enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    public void testReconcileMisalignedTilingsFromTwoScansFoldOnce() throws Exception {
        // THE central orthogonal-model guarantee: two scans of one file PAGE the same stripe
        // differently — scan A covers stripe 0 in one fragment, scan B splits it at a different page
        // boundary — yet because attribution is record-canonical the interval-cover folds ONE chain
        // to the same count. 100, never 100+100 or 100+40+60. Double-count is unrepresentable.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            // Scan A: stripe 0 in one page [0,100).
            Map<String, Object> a = stripeFragment(mtime, "fp", 100L, 1024L, 0, 0, 100, true, true, true);
            // Scan B: same stripe 0, split at byte 30 (different batchSize/chunking) into [0,30)+[30,100).
            Map<String, Object> b1 = stripeFragment(mtime, "fp", 30L, 1024L, 0, 0, 30, true, false, false);
            Map<String, Object> b2 = stripeFragment(mtime, "fp", 70L, 1024L, 0, 30, 100, false, true, true);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(a, b1, b2)));

            SchemaCacheEntry enriched = warm(service, key);
            assertEquals(
                "misaligned page tilings of one stripe must fold once, not double-count",
                100L,
                enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    public void testReconcileStripeSplitAcrossChunksTiles() throws Exception {
        // A chunk boundary lands mid-stripe (the seekable/multi-node case): stripe 0's head fragment
        // comes from chunk A (atStripeStart, not atStripeEnd — chunk ended mid-stripe) and its tail from
        // chunk B (atStripeEnd). The two record-canonical, contiguous fragments tile the stripe.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            Map<String, Object> chunkA = stripeFragment(mtime, "fp", 55L, 1024L, 0, 0, 70, true, false, false);
            Map<String, Object> chunkB = stripeFragment(mtime, "fp", 45L, 1024L, 0, 70, 100, false, true, true);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(chunkA, chunkB)));

            SchemaCacheEntry enriched = warm(service, key);
            assertEquals(
                "a stripe split across chunks must tile and fold",
                100L,
                enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    public void testReconcileGapNotFolded() throws Exception {
        // Fragments that leave a gap before reaching the stripe end (a lost chunk) are incomplete: the
        // interval-cover hits a gap, the stripe is skipped, and the warm query re-scans — never an
        // under-count.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            Map<String, Object> head = stripeFragment(mtime, "fp", 40L, 1024L, 0, 0, 40, true, false, false);
            Map<String, Object> tail = stripeFragment(mtime, "fp", 30L, 1024L, 0, 60, 100, false, true, true); // gap [40,60)

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(head, tail)));

            SchemaCacheEntry untouched = warm(service, key);
            assertNull("a gap must leave the stripe uncommitted", untouched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    public void testReconcileNoStartAnchorNotFolded() throws Exception {
        // A stripe whose first record was never observed (no atStripeStart fragment — the prefix chunk
        // was lost) cannot be anchored: incomplete, safe-miss. Guards against treating a missing-prefix
        // suffix as a complete stripe.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            Map<String, Object> suffix = stripeFragment(mtime, "fp", 60L, 1024L, 0, 40, 100, false, true, true); // no atStripeStart

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(suffix)));

            SchemaCacheEntry untouched = warm(service, key);
            assertNull("an unanchored stripe must not fold", untouched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    public void testReconcileMultiStripeFileFoldsAcrossStripes() throws Exception {
        // Two complete stripes + EOF marker: per-stripe folds commit, the whole-file fold sums 0..K.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            Map<String, Object> s0 = stripeFragment(mtime, "fp", 60L, 100L, 0, 0, 100, true, true, false);
            Map<String, Object> s1 = stripeFragment(mtime, "fp", 40L, 100L, 1, 100, 180, true, true, true);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(s0, s1)));

            SchemaCacheEntry enriched = warm(service, key);
            assertEquals(
                "whole-file fold sums committed stripes 0..K",
                100L,
                enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
            assertNull(
                "stripe bookkeeping compacted after a complete fold",
                enriched.safeMetadata().get(ExternalStats.STRIPE_LAST_INDEX_KEY)
            );
        }
    }

    public void testStripeMinMaxCoercedToResolvedTypeAcrossSampledTypeFlap() throws Exception {
        // The aggregate's resolved type, pushed down to the stats. A UInt64-style column the entry resolved
        // to DOUBLE can be harvested as a Long on a stripe whose sampled values all fit a long, and as a
        // Double on a stripe that saw a bigger value. Before the fix, folding the Long extremum against the
        // Double one hit SplitStats's "Long+Double intentionally incompatible" branch -> POISON -> the
        // column's min/max was dropped -> warm MIN/MAX re-scanned forever. The fix coerces each stripe's
        // min/max to the resolved DOUBLE up front, so the fold sees only doubles and the whole-file min/max
        // survives, bit-identical to what a full MIN/MAX(double) scan computes.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/events.ndjson";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".ndjson", "", Map.of("format", "ndjson")),
                false
            );
            seedSchemaCacheTyped(service, key, path, "fp", "uid", DataType.DOUBLE);

            Map<String, Object> s0 = stripeFragment(mtime, "fp", 60L, 100L, 0, 0, 100, true, true, false);
            s0.put(SourceStatisticsSerializer.columnMinKey("uid"), 10L); // stripe-0 harvested uid as LONG
            s0.put(SourceStatisticsSerializer.columnMaxKey("uid"), 50L);
            Map<String, Object> s1 = stripeFragment(mtime, "fp", 40L, 100L, 1, 100, 180, true, true, true);
            s1.put(SourceStatisticsSerializer.columnMinKey("uid"), 20.0); // stripe-1 harvested uid as DOUBLE
            s1.put(SourceStatisticsSerializer.columnMaxKey("uid"), 90.0);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(s0, s1)));

            SchemaCacheEntry enriched = warm(service, key);
            Object min = enriched.safeMetadata().get(SourceStatisticsSerializer.columnMinKey("uid"));
            Object max = enriched.safeMetadata().get(SourceStatisticsSerializer.columnMaxKey("uid"));
            assertNotNull("whole-file uid MIN must survive the Long/Double stripe flap (no POISON)", min);
            assertNotNull("whole-file uid MAX must survive the Long/Double stripe flap (no POISON)", max);
            assertEquals("min folded as the resolved DOUBLE", 10.0, ((Number) min).doubleValue(), 0.0);
            assertEquals("max folded as the resolved DOUBLE", 90.0, ((Number) max).doubleValue(), 0.0);
            assertTrue("min is served as the resolved type (Double)", min instanceof Double);
            assertTrue("max is served as the resolved type (Double)", max instanceof Double);
        }
    }

    public void testWholeFileUnrepresentableStatDroppedForLongColumn() throws Exception {
        // The serve-side wrong-answer guard. If a column the entry resolved to LONG receives a Double min/max
        // that exceeds Long range (the genuinely inconsistent case), it must NOT be stored — otherwise the
        // serve would coerce it via ((Number) value).longValue() and emit overflow garbage. The whole-file
        // path has no POISON fold, so the unrepresentable value is dropped and the column safe-misses.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/events.ndjson";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".ndjson", "", Map.of("format", "ndjson")),
                false
            );
            seedSchemaCacheTyped(service, key, path, "fp", "uid", DataType.LONG);

            Map<String, Object> wholeFile = wholeFileStats(mtime, "fp", 100L);
            wholeFile.put(SourceStatisticsSerializer.columnMinKey("uid"), 1.0e19); // > Long.MAX, not long-representable
            wholeFile.put(SourceStatisticsSerializer.columnMaxKey("uid"), 2.0e19);
            service.reconcileSourceStats(Map.of(path, wholeFile));

            SchemaCacheEntry enriched = warm(service, key);
            assertFalse(
                "an unrepresentable Double must not be stored as a LONG column's min (would serve overflow garbage)",
                enriched.safeMetadata().containsKey(SourceStatisticsSerializer.columnMinKey("uid"))
            );
            assertFalse(
                "an unrepresentable Double must not be stored as a LONG column's max",
                enriched.safeMetadata().containsKey(SourceStatisticsSerializer.columnMaxKey("uid"))
            );
        }
    }

    public void testWholeFileUnrepresentableStatNeutralizesStaleCommittedExtremum() throws Exception {
        // F7 (elastic/elasticsearch#150920): the whole-file reconcile putAll-overlays the new contribution onto
        // the existing entry. If a later scan's extremum is unrepresentable in the resolved type, merely REMOVING
        // the value key would let the PRIOR committed value survive the overlay and serve a stale (wrong) warm
        // answer. The reconcile must write the unservable MARKER so marker-wins normalization forces a safe-miss.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/events.ndjson";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".ndjson", "", Map.of("format", "ndjson")),
                false
            );
            seedSchemaCacheTyped(service, key, path, "fp", "uid", DataType.LONG);

            // A good LONG min/max commits first.
            Map<String, Object> good = wholeFileStats(mtime, "fp", 100L);
            good.put(SourceStatisticsSerializer.columnMinKey("uid"), 5L);
            good.put(SourceStatisticsSerializer.columnMaxKey("uid"), 90L);
            service.reconcileSourceStats(Map.of(path, good));

            // A later scan of the same file yields a Double past Long range (inconsistent). The stale 5/90 must be
            // neutralized, not left to serve.
            Map<String, Object> bad = wholeFileStats(mtime, "fp", 100L);
            bad.put(SourceStatisticsSerializer.columnMinKey("uid"), 1.0e19);
            bad.put(SourceStatisticsSerializer.columnMaxKey("uid"), 2.0e19);
            service.reconcileSourceStats(Map.of(path, bad));

            SchemaCacheEntry enriched = warm(service, key);
            assertTrue(
                "the unservable marker must be written so a stale committed min cannot survive the putAll overlay",
                enriched.safeMetadata().containsKey(SourceStatisticsSerializer.columnMinUnservableKey("uid"))
            );
            SplitStats ss = SplitStats.of(enriched.safeMetadata());
            assertNull("stale min must not be servable (marker-wins safe-miss)", ss.columnMin("uid"));
            assertNull("stale max must not be servable (marker-wins safe-miss)", ss.columnMax("uid"));
        }
    }

    public void testCoerceColumnStatsToResolvedTypesRules() {
        List<DatasetField> columns = List.of(
            DatasetField.value("d", DataType.DOUBLE, true),
            DatasetField.value("l", DataType.LONG, true),
            DatasetField.value("i", DataType.INTEGER, true),
            DatasetField.value("kw", DataType.KEYWORD, true)
        );

        // DOUBLE column: a Long extremum widens to Double (exact for an extremum — monotonic rounding).
        Map<String, Object> in = new LinkedHashMap<>();
        in.put(SourceStatisticsSerializer.columnMinKey("d"), 7L);
        in.put(SourceStatisticsSerializer.columnMaxKey("d"), 7.0); // already Double -> unchanged
        // LONG column: an Integer widens to Long; an exact-integral Double narrows to Long.
        in.put(SourceStatisticsSerializer.columnMinKey("l"), Integer.valueOf(3));
        in.put(SourceStatisticsSerializer.columnMaxKey("l"), 9.0);
        // INTEGER column: an in-range Long narrows to Integer.
        in.put(SourceStatisticsSerializer.columnMinKey("i"), 5L);
        // KEYWORD column: BytesRef-style value is left untouched.
        in.put(SourceStatisticsSerializer.columnMinKey("kw"), "alpha");

        Map<String, Object> out = ExternalSourceCacheService.coerceColumnStatsToResolvedTypes(in, columns, false);
        assertEquals(Double.valueOf(7.0), out.get(SourceStatisticsSerializer.columnMinKey("d")));
        assertEquals(Double.valueOf(7.0), out.get(SourceStatisticsSerializer.columnMaxKey("d")));
        assertEquals(Long.valueOf(3L), out.get(SourceStatisticsSerializer.columnMinKey("l")));
        assertEquals(Long.valueOf(9L), out.get(SourceStatisticsSerializer.columnMaxKey("l")));
        assertEquals(Integer.valueOf(5), out.get(SourceStatisticsSerializer.columnMinKey("i")));
        assertEquals("alpha", out.get(SourceStatisticsSerializer.columnMinKey("kw")));

        // Unrepresentable: a Double past Long range for a LONG column. dropUnrepresentable=false leaves it
        // (the stripe path relies on the POISON fold); =true drops it (the whole-file path, no POISON).
        Map<String, Object> big = new LinkedHashMap<>();
        big.put(SourceStatisticsSerializer.columnMaxKey("l"), 1.0e19);
        assertEquals(
            "left for POISON on the stripe path",
            Double.valueOf(1.0e19),
            ExternalSourceCacheService.coerceColumnStatsToResolvedTypes(big, columns, false)
                .get(SourceStatisticsSerializer.columnMaxKey("l"))
        );
        assertFalse(
            "dropped on the whole-file path",
            ExternalSourceCacheService.coerceColumnStatsToResolvedTypes(big, columns, true)
                .containsKey(SourceStatisticsSerializer.columnMaxKey("l"))
        );
    }

    /**
     * A NON-Number extremum on a numeric-typed column — cross-declaration garbage, e.g. a keyword min reconciled onto a
     * column another dataset over the same file declares DOUBLE (the reconcile matches on path+mtime+config, never the
     * declared type). It must be DROPPED and marked unservable so the serve safe-misses, never left in the map where
     * {@code buildBlock}'s {@code (Number)} cast would {@code ClassCastException}. Holds on both the stripe path and the
     * whole-file path — a non-Number extremum is never servable on a numeric column.
     */
    public void testCoerceColumnStatsToResolvedTypesDropsNonNumberOnNumericColumn() {
        List<DatasetField> columns = List.of(DatasetField.value("v", DataType.DOUBLE, true));
        for (boolean dropUnrepresentable : new boolean[] { false, true }) {
            Map<String, Object> in = new LinkedHashMap<>();
            in.put(SourceStatisticsSerializer.columnMinKey("v"), "alpha"); // keyword min landed on a DOUBLE column
            in.put(SourceStatisticsSerializer.columnMaxKey("v"), 42.0);    // a valid Double max — must survive untouched
            Map<String, Object> out = ExternalSourceCacheService.coerceColumnStatsToResolvedTypes(in, columns, dropUnrepresentable);
            assertFalse(
                "non-Number min must be dropped (dropUnrepresentable=" + dropUnrepresentable + ")",
                out.containsKey(SourceStatisticsSerializer.columnMinKey("v"))
            );
            assertEquals(
                "and marked unservable so the serve safe-misses",
                Boolean.TRUE,
                out.get(SourceStatisticsSerializer.columnMinUnservableKey("v"))
            );
            assertEquals("a valid Double max is left intact", Double.valueOf(42.0), out.get(SourceStatisticsSerializer.columnMaxKey("v")));
        }
    }

    public void testCoerceColumnStatsToResolvedTypesUnrepresentableValuesNeverTruncate() {
        List<DatasetField> columns = List.of(DatasetField.value("i", DataType.INTEGER, true), DatasetField.value("l", DataType.LONG, true));

        Map<String, Object> in = new LinkedHashMap<>();
        // INTEGER column, Long past int range: (int) 5_000_000_000L is 705_032_704 — coercing instead of
        // dropping would serve that garbage as a warm MIN.
        in.put(SourceStatisticsSerializer.columnMinKey("i"), 5_000_000_000L);
        // INTEGER column, Short value: representable, must coerce (not drop) via the Short/Byte widening arm.
        in.put(SourceStatisticsSerializer.columnMaxKey("i"), Short.valueOf((short) 7));
        // LONG column, non-finite doubles: no exact long exists. (long) POSITIVE_INFINITY clamps to
        // Long.MAX_VALUE — coercing would serve that as a warm extremum.
        in.put(SourceStatisticsSerializer.columnMinKey("l"), Double.POSITIVE_INFINITY);
        in.put(SourceStatisticsSerializer.columnMaxKey("l"), Double.NaN);

        Map<String, Object> out = ExternalSourceCacheService.coerceColumnStatsToResolvedTypes(in, columns, true);
        assertFalse(
            "an out-of-int-range Long must be dropped for an INTEGER column, never truncated",
            out.containsKey(SourceStatisticsSerializer.columnMinKey("i"))
        );
        assertEquals(Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMinUnservableKey("i")));
        assertEquals(
            "a Short widens exactly to the INTEGER column",
            Integer.valueOf(7),
            out.get(SourceStatisticsSerializer.columnMaxKey("i"))
        );
        // Non-finite doubles execute the isFinite guard in toExactLong; note the round-trip check right after it
        // also rejects them ((double) (long) d never equals NaN/Infinity), so the guard is belt-and-braces —
        // these assertions pin the drop outcome, whichever check produces it.
        assertFalse(out.containsKey(SourceStatisticsSerializer.columnMinKey("l")));
        assertEquals(Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMinUnservableKey("l")));
        assertFalse(out.containsKey(SourceStatisticsSerializer.columnMaxKey("l")));
        assertEquals(Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMaxUnservableKey("l")));
    }

    public void testColumnValueCountFoldsAcrossStripesAsSum() throws Exception {
        // COUNT(col) is served from the harvested value count. Across stripes it must SUM (each stripe holds
        // the non-null value count of its own rows), so a multivalued column's whole-file COUNT is the total
        // value count, not the row count.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/events.ndjson";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".ndjson", "", Map.of("format", "ndjson")),
                false
            );
            seedSchemaCacheTyped(service, key, path, "fp", "tags", DataType.KEYWORD);

            Map<String, Object> s0 = stripeFragment(mtime, "fp", 60L, 100L, 0, 0, 100, true, true, false);
            s0.put(SourceStatisticsSerializer.columnValueCountKey("tags"), 130L); // 60 rows, 130 values
            Map<String, Object> s1 = stripeFragment(mtime, "fp", 40L, 100L, 1, 100, 180, true, true, true);
            s1.put(SourceStatisticsSerializer.columnValueCountKey("tags"), 95L); // 40 rows, 95 values

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(s0, s1)));

            SchemaCacheEntry enriched = warm(service, key);
            Object vc = enriched.safeMetadata().get(SourceStatisticsSerializer.columnValueCountKey("tags"));
            assertNotNull("value_count must fold across stripes", vc);
            assertEquals("value_count folds as SUM (130 + 95), independent of the 100-row count", 225L, ((Number) vc).longValue());
        }
    }

    public void testStripeFoldDropsColumnMissingFromSomeStripe() throws Exception {
        // Under the default PROJECTED scope, different cold queries harvest different columns, so one file's
        // committed stripes can carry non-uniform column sets. The text within-file fold uses
        // implicitNullsForAbsentColumn=false: a column present in only SOME stripes is DROPPED (so the serve
        // safe-misses), NOT folded under the footer implicit-nulls contract (which would fold the missing
        // stripe's rows into the column's null_count and under-count COUNT(col) / serve a subset MIN/MAX).
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/events.ndjson";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".ndjson", "", Map.of("format", "ndjson")),
                false
            );
            List<DatasetField> schema = List.of(datasetColumn("a", DataType.LONG, true), datasetColumn("b", DataType.LONG, true));
            service.getOrComputeSchema(
                key,
                k -> SchemaCacheEntry.from(schema, "ndjson", path, Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp"), Map.of())
            );

            // stripe 0 harvested only column a; stripe 1 (EOF) harvested only column b.
            Map<String, Object> s0 = stripeFragment(mtime, "fp", 60L, 100L, 0, 0, 100, true, true, false);
            s0.put(SourceStatisticsSerializer.columnValueCountKey("a"), 60L);
            s0.put(SourceStatisticsSerializer.columnNullCountKey("a"), 0L);
            Map<String, Object> s1 = stripeFragment(mtime, "fp", 40L, 100L, 1, 100, 180, true, true, true);
            s1.put(SourceStatisticsSerializer.columnValueCountKey("b"), 40L);
            s1.put(SourceStatisticsSerializer.columnNullCountKey("b"), 0L);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(s0, s1)));

            SchemaCacheEntry enriched = warm(service, key);
            // rowCount still folds (60 + 40), but neither column survives -> COUNT(a)/COUNT(b) safe-miss.
            assertEquals(100L, ((Number) enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
            assertFalse(
                "column a, present in only one stripe, must be dropped (safe-miss) not implicit-null-folded",
                enriched.safeMetadata().containsKey(SourceStatisticsSerializer.columnValueCountKey("a"))
            );
            assertFalse(
                "column b, present in only one stripe, must be dropped (safe-miss)",
                enriched.safeMetadata().containsKey(SourceStatisticsSerializer.columnValueCountKey("b"))
            );
        }
    }

    public void testStripeFoldKeepsColumnAcrossEmptyStripeGap() throws Exception {
        // The empty-stripe exemption (the other half of the false-fold change): a uniform column observed in
        // every NON-EMPTY stripe must survive even when a record-empty (0-row) edge stripe in the byte-range
        // cover carries no column stats. Without the exemption the column would be wrongly dropped (loss of
        // short-circuit). This is the surviving-column regression guard.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/events.ndjson";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".ndjson", "", Map.of("format", "ndjson")),
                false
            );
            seedSchemaCacheTyped(service, key, path, "fp", "v", DataType.LONG);

            // stripe 0: 60 rows with col v; stripe 1: EMPTY (0 rows, no col); stripe 2 (EOF): 40 rows with col v.
            Map<String, Object> s0 = stripeFragment(mtime, "fp", 60L, 100L, 0, 0, 100, true, true, false);
            s0.put(SourceStatisticsSerializer.columnValueCountKey("v"), 60L);
            s0.put(SourceStatisticsSerializer.columnNullCountKey("v"), 0L);
            Map<String, Object> s1empty = stripeFragment(mtime, "fp", 0L, 100L, 1, 100, 100, true, true, false);
            Map<String, Object> s2 = stripeFragment(mtime, "fp", 40L, 100L, 2, 100, 180, true, true, true);
            s2.put(SourceStatisticsSerializer.columnValueCountKey("v"), 40L);
            s2.put(SourceStatisticsSerializer.columnNullCountKey("v"), 0L);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(s0, s1empty, s2)));

            SchemaCacheEntry enriched = warm(service, key);
            assertEquals(100L, ((Number) enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
            Object vc = enriched.safeMetadata().get(SourceStatisticsSerializer.columnValueCountKey("v"));
            assertNotNull("column v must survive the empty-stripe gap (not dropped)", vc);
            assertEquals("COUNT(v) folds across the non-empty stripes (60 + 40)", 100L, ((Number) vc).longValue());
        }
    }

    /**
     * Stripe state is a measurement, so it lands in the statistics store under the read that produced it, and
     * the schema record is never written by the stripe path at all.
     * <p>
     * This case used to pin a GUARD: both kinds of fact shared one store, so {@code collectMatchingEntries}
     * returned statistics records too, and {@code applyStripeDelta} had to skip them explicitly or it would
     * normalise one read's extrema against another read's types — which it did, because the sibling whole-file
     * arm had that check and this one did not. There is nothing left to guard. The schema store holds one kind
     * of fact, so the delta cannot be handed the wrong thing, and the types it coerces against are the schema
     * record's own because the read-shape gate established that the delta's read IS that record's read.
     * <p>
     * What is asserted now is the placement, and that the coercion still happens where it should: a DOUBLE
     * column and a long past 2^53 show the extremum rounding in the committed stripe, which is the behaviour
     * the old guard existed to keep off the wrong record.
     */
    public void testStripeStateLandsInTheStatisticsStoreNotOnTheSchemaRecord() throws Exception {
        long mtime = 1000L;
        long pastExactDoubleRange = 9007199254740993L; // 2^53 + 1
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/stripes.csv";
            SchemaCacheKey key = seedDoubleTypedRecord(service, path, mtime, "own");

            Map<String, Object> delta = stripeFragment(mtime, "fp", 30L, 100L, 0, 0, 100, true, true, false);
            delta.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "own");
            delta.put(SourceStatisticsSerializer.STATS_COL_PREFIX + "v.min", pastExactDoubleRange);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(delta)));

            // The schema record is untouched: it describes the file, and a stripe is a measurement.
            SchemaCacheEntry schemaRecord = service.getSchemaIfPresent(key);
            assertNotNull(schemaRecord);
            assertNull(
                "the stripe path must not write the schema record",
                schemaRecord.safeMetadata().get(ExternalStats.STRIPE_ENTRY_PREFIX + "0")
            );

            // The measurement is at the statistics address for the read that produced it.
            Map<String, Object> stats = service.getStatistics(StatisticsKey.of(key, "own"));
            assertNotNull("the delta lands at its own read's address", stats);
            @SuppressWarnings("unchecked")
            Map<String, Object> stripe0 = (Map<String, Object>) stats.get(ExternalStats.STRIPE_ENTRY_PREFIX + "0");
            assertNotNull(stripe0);

            // And the coercion still runs, against the schema record's types: DOUBLE cannot hold 2^53+1, so the
            // committed stripe carries the rounded value. Compared as a long, because casting the long to
            // double rounds it identically and a double-to-double comparison would compare the rounded value
            // with itself.
            Object coerced = stripe0.get(SourceStatisticsSerializer.STATS_COL_PREFIX + "v.min");
            assertTrue("DOUBLE coercion is live on this path, got " + coerced, coerced instanceof Double);
            assertNotEquals(
                "2^53+1 does not survive DOUBLE, which is why it must be coerced against the right types",
                pastExactDoubleRange,
                ((Number) coerced).longValue()
            );
        }
    }

    /**
     * A declared-strict key DOES get a statistics record, and the split is what made that worth doing.
     * <p>
     * Before the stores were separated, a statistics record derived from a strict key was write-only:
     * {@code strictSingleFileMetadata} is the only site minting {@code declaredStrict=true}, every lookup built
     * its key with {@code declaredStrict=false}, and the record could never be read — so the reconcile refused
     * to file one rather than charge the schema budget for an address nothing asked for. That refusal was a
     * workaround for the shared store, not a decision about the rail.
     * <p>
     * Now the rail is wired by construction: a statistics address composes the file key it was derived from, so
     * the strict record's measurements are reachable from the strict record, and nothing has to agree about a
     * flag for that to work.
     */
    public void testAStrictDeclaredKeyGetsItsOwnReadableStatistics() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/strict.csv";
            long mtime = 1000L;
            DatasetIdentity id = TestDatasetIdentities.identity(".csv", "id", Map.of());
            SchemaCacheKey strictKey = SchemaCacheKey.build(path, mtime, id, true);
            SchemaCacheKey inferredKey = SchemaCacheKey.build(path, mtime, id, false);
            assertTrue("precondition: this is the declared-strict rail", strictKey.declaredStrict());
            assertNotEquals("and it is a different address from the inferred record", strictKey, inferredKey);

            List<DatasetField> schema = List.of(datasetColumn("a", DataType.LONG, true));
            for (SchemaCacheKey key : List.of(strictKey, inferredKey)) {
                service.getOrComputeSchema(
                    key,
                    k -> SchemaCacheEntry.from(
                        schema,
                        "csv",
                        path,
                        Map.of(
                            ExternalStats.CONFIG_FINGERPRINT_KEY,
                            "fp",
                            ExternalStats.MTIME_MILLIS_KEY,
                            mtime,
                            ExternalStats.READ_CONFIG_FINGERPRINT_KEY,
                            "own"
                        ),
                        Map.of()
                    )
                );
            }

            Map<String, Object> foreign = new LinkedHashMap<>();
            foreign.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            foreign.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
            foreign.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "other");
            foreign.put(SourceStatisticsSerializer.STATS_COL_PREFIX + "a.max", 42L);
            service.reconcileSourceStats(Map.of(path, foreign));

            Map<String, Object> strictStats = service.getStatistics(StatisticsKey.of(strictKey, "other"));
            assertNotNull("the strict rail gets its own read-addressed statistics", strictStats);
            assertEquals(42L, strictStats.get(SourceStatisticsSerializer.STATS_COL_PREFIX + "a.max"));

            // And the two rails stay separate, which is the property the declaredStrict component carries: the
            // strict record's measurements are not the inferred record's, even over the same file and read.
            Map<String, Object> inferredStats = service.getStatistics(StatisticsKey.of(inferredKey, "other"));
            assertNotNull(inferredStats);
            assertNotEquals(
                "a strict address and an inferred address are different addresses",
                StatisticsKey.of(strictKey, "other"),
                StatisticsKey.of(inferredKey, "other")
            );
        }
    }

    /** A per-file schema record typing {@code v} as DOUBLE, stamped with the given read configuration. */
    private static SchemaCacheKey seedDoubleTypedRecord(ExternalSourceCacheService service, String path, long mtime, String readConfig)
        throws Exception {
        SchemaCacheKey key = SchemaCacheKey.build(path, mtime, TestDatasetIdentities.identity(".csv", "id", Map.of()), false);
        List<DatasetField> schema = List.of(datasetColumn("v", DataType.DOUBLE, true));
        service.getOrComputeSchema(
            key,
            k -> SchemaCacheEntry.from(
                schema,
                "csv",
                path,
                Map.of(
                    ExternalStats.CONFIG_FINGERPRINT_KEY,
                    "fp",
                    ExternalStats.MTIME_MILLIS_KEY,
                    mtime,
                    ExternalStats.READ_CONFIG_FINGERPRINT_KEY,
                    readConfig
                ),
                Map.of()
            )
        );
        return key;
    }

    public void testReconcileAccumulatesStripesAcrossQueries() throws Exception {
        // Stripe knowledge composes across queries: query A commits stripe 0 (no EOF observed), query B
        // commits stripe 1 + EOF; the whole-file fold fires only once the union is complete.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            service.reconcileSourceStatsFromContributions(
                Map.of(path, List.of(stripeFragment(mtime, "fp", 30L, 100L, 0, 0, 100, true, true, false)))
            );
            SchemaCacheEntry afterA = warm(service, key);
            assertNull("incomplete after query A", afterA.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertNotNull("stripe 0 committed by A", afterA.safeMetadata().get(ExternalStats.STRIPE_ENTRY_PREFIX + "0"));

            service.reconcileSourceStatsFromContributions(
                Map.of(path, List.of(stripeFragment(mtime, "fp", 70L, 100L, 1, 100, 150, true, true, true)))
            );
            SchemaCacheEntry afterB = warm(service, key);
            assertEquals("stripes from two queries compose", 100L, afterB.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /**
     * WRONG-DATA regression: stripe ordinals are only comparable within one grid. Commits from data nodes
     * running DIFFERENT stripe.size values (rolling restart / config drift) used to interleave into one
     * entry — grid-B's stripe 1 overwrote grid-A's stripe 1 while grid-A's EOF marker survived, so the
     * 0..K fold served a row count covering only part of the file over a "complete" cover. The entry now
     * carries a grid stamp: a delta on a different grid CLEARS the stale stripe state and accumulation
     * restarts on the new grid (safe-miss), converging once the new grid covers the file.
     */
    public void testMixedStripeGridsResetInsteadOfCorrupting() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            // 200-byte file. Grid A=100: stripes {0:[0,100), 1:[100,200)}. Grid B=50: stripes 0..3.
            // Round 1 (grid A): the tail stripe + EOF. No fold yet (stripe 0 missing).
            service.reconcileSourceStatsFromContributions(
                Map.of(path, List.of(stripeFragment(mtime, "fp", 6L, 100L, 1, 100, 200, true, true, true)))
            );
            SchemaCacheEntry afterA = warm(service, key);
            assertNull("incomplete on grid A", afterA.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals("grid A stamped", 100L, afterA.safeMetadata().get(ExternalStats.STRIPE_GRID_KEY));

            // Round 2 (grid B): stripes 0..1 of the finer grid, no EOF. Pre-fix this overwrote grid-A's
            // stripe 1 while its EOF marker survived -> fold 0..1 -> row_count 5 (truth 11) served.
            service.reconcileSourceStatsFromContributions(
                Map.of(
                    path,
                    List.of(
                        stripeFragment(mtime, "fp", 2L, 50L, 0, 0, 50, true, true, false),
                        stripeFragment(mtime, "fp", 3L, 50L, 1, 50, 100, true, true, false)
                    )
                )
            );
            SchemaCacheEntry afterB = warm(service, key);
            assertNull(
                "grid change must reset, NEVER fold mixed grids",
                afterB.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
            assertEquals("re-stamped to grid B", 50L, afterB.safeMetadata().get(ExternalStats.STRIPE_GRID_KEY));
            assertNull("grid-A EOF marker cleared", afterB.safeMetadata().get(ExternalStats.STRIPE_LAST_INDEX_KEY));

            // Round 3 (grid B): the rest of the file + EOF -> converges to the exact count on the new grid.
            service.reconcileSourceStatsFromContributions(
                Map.of(
                    path,
                    List.of(
                        stripeFragment(mtime, "fp", 2L, 50L, 2, 100, 150, true, true, false),
                        stripeFragment(mtime, "fp", 4L, 50L, 3, 150, 200, true, true, true)
                    )
                )
            );
            SchemaCacheEntry afterC = warm(service, key);
            assertEquals(
                "accumulation converges on the new grid",
                11L,
                afterC.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    /**
     * Regression test for the second, TTL-independent mechanism of the ndjson warm-COUNT loss: a many-stripe file's
     * entry must NOT keep its per-stripe sub-entries once the whole-file 0..K fold is complete. Retaining them
     * makes the entry weight O(stripe count); a multi-file glob of such entries overflows the schema-cache weight
     * budget, the LRU evicts already-committed sibling entries, and the all-or-nothing multi-file warm serve
     * re-scans. After a complete fold the entry must hold ONLY the whole-file _stats.* (no _stats.stripe.*),
     * keeping its weight O(1) and its estimatedBytes small regardless of stripe count.
     */
    public void testManyStripeEntryCompactedToConstantWeightAfterCompleteFold() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/big.ndjson";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".ndjson", "", Map.of("format", "ndjson")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            int stripes = 500;
            long grid = 100L;
            List<Map<String, Object>> fragments = new ArrayList<>(stripes);
            for (int k = 0; k < stripes; k++) {
                boolean last = k == stripes - 1;
                fragments.add(stripeFragment(mtime, "fp", 3L, grid, k, k * grid, (k + 1) * grid, true, true, last));
            }
            service.reconcileSourceStatsFromContributions(Map.of(path, fragments));

            SchemaCacheEntry enriched = warm(service, key);
            assertEquals(
                "whole-file fold sums every stripe",
                (long) stripes * 3L,
                enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
            long stripeSubEntries = enriched.safeMetadata()
                .keySet()
                .stream()
                .filter(kk -> kk.startsWith(ExternalStats.STRIPE_ENTRY_PREFIX))
                .count();
            assertEquals("no per-stripe sub-entries retained after a complete fold", 0L, stripeSubEntries);
            assertNull("stripe EOF marker compacted", enriched.safeMetadata().get(ExternalStats.STRIPE_LAST_INDEX_KEY));
            assertNull("stripe grid stamp compacted", enriched.safeMetadata().get(ExternalStats.STRIPE_GRID_KEY));
            // The entry weight must not scale with stripe count: 500 stripes must weigh no more than a small
            // constant over a fold-only entry (a retained-stripe entry would be tens of KB heavier).
            assertThat("compacted entry weight must be O(1), not O(stripe count)", enriched.estimatedBytes(), lessThan(2_000L));
        }
    }

    /**
     * Schema records of one file that differ only in their sample depth share one statistics address, so a stripe
     * delta must be applied to it once. The cover here completes across two commits: the first record's pass folds
     * and compacts, and a second pass over the same address would read the compacted record back, find no grid
     * stamp, and re-commit only the completing delta's stripes, which cannot fold on their own, so the stripe
     * bookkeeping the compaction removed would stay beside the whole-file statistics.
     */
    public void testStripeDeltaAppliedOnceToAStatisticsAddressSharedAcrossSampleDepths() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            DatasetIdentity identity = TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv"));
            SchemaCacheKey whole = SchemaCacheKey.build(path, mtime, identity, false);
            SchemaCacheKey shared = SchemaCacheKey.buildShared(path, mtime, identity, 100);
            seedSchemaCache(service, whole, path, "fp");
            seedSchemaCache(service, shared, path, "fp");

            service.reconcileSourceStatsFromContributions(
                Map.of(path, List.of(stripeFragment(mtime, "fp", 30L, 100L, 0, 0, 100, true, true, false)))
            );
            service.reconcileSourceStatsFromContributions(
                Map.of(path, List.of(stripeFragment(mtime, "fp", 70L, 100L, 1, 100, 150, true, true, true)))
            );

            assertEquals("one statistics record for the one read", 1, service.statisticsCache().count());
            Map<String, Object> statistics = service.getStatistics(StatisticsKey.of(whole, null));
            assertNotNull(statistics);
            assertEquals("the cover completed across both commits", 100L, statistics.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals(
                "no stripe bookkeeping survives the completed fold",
                List.of(),
                statistics.keySet().stream().filter(ExternalStats::isStripeBookkeeping).toList()
            );
            for (SchemaCacheKey key : List.of(whole, shared)) {
                assertEquals(key.toString(), 100L, warm(service, key).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            }
        }
    }

    public void testReconcileEmptyStripeFromOversizedRecord() throws Exception {
        // A record larger than the grid skips an ordinal entirely — the reader emits an explicit
        // zero-length empty fragment for it (atStripeStart & atStripeEnd). The whole-file fold counts
        // every row once across the non-empty stripes; the empty stripe contributes 0.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            long grid = 100L;
            // Stripe 0 holds a giant record [0,250); stripe 1 is empty (its line falls inside the record);
            // stripe 2 holds the tail.
            Map<String, Object> s0 = stripeFragment(mtime, "fp", 5L, grid, 0, 0, 250, true, true, false);
            Map<String, Object> s1empty = stripeFragment(mtime, "fp", 0L, grid, 1, 250, 250, true, true, false);
            Map<String, Object> s2 = stripeFragment(mtime, "fp", 5L, grid, 2, 250, 300, true, true, true);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(s0, s1empty, s2)));

            SchemaCacheEntry enriched = warm(service, key);
            assertEquals(
                "every row counted once across the empty-stripe gap",
                10L,
                enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
            assertNull(
                "stripe bookkeeping compacted after a complete fold",
                enriched.safeMetadata().get(ExternalStats.STRIPE_LAST_INDEX_KEY)
            );
        }
    }

    public void testConcurrentDistinctStripeCommitsAccumulateWithoutLostUpdate() throws Exception {
        // N queries each commit a distinct complete stripe of the same file at the same instant. The
        // per-path commit lock must serialize the read-modify-write so no stripe is dropped: the
        // whole-file fold equals the sum of all stripes and stripes 0..N-1 + EOF are all present.
        // Without the lock, concurrent commits each snapshot the same entry and the later put drops the
        // earlier stripe (lost update) — this is the cross-query concurrency bug the lock guards.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            long grid = 100L;
            int stripes = 16;
            long rowsPerStripe = 10L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(stripes);
            ExecutorService exec = Executors.newFixedThreadPool(stripes);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            try {
                for (int i = 0; i < stripes; i++) {
                    final int ordinal = i;
                    exec.submit(() -> {
                        try {
                            start.await();
                            long s = ordinal * grid;
                            boolean eof = ordinal == stripes - 1;
                            service.reconcileSourceStatsFromContributions(
                                Map.of(
                                    path,
                                    List.of(stripeFragment(mtime, "fp", rowsPerStripe, grid, ordinal, s, s + grid, true, true, eof))
                                )
                            );
                        } catch (Throwable t) {
                            failure.compareAndSet(null, t);
                        } finally {
                            done.countDown();
                        }
                    });
                }
                start.countDown();
                assertTrue("commits did not finish", done.await(30, java.util.concurrent.TimeUnit.SECONDS));
            } finally {
                exec.shutdown();
            }
            assertNull("commit threw under contention: " + failure.get(), failure.get());

            SchemaCacheEntry enriched = warm(service, key);
            assertEquals(
                "no stripe lost under concurrent commits",
                stripes * rowsPerStripe,
                enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
            assertNull(
                "stripe bookkeeping compacted after a complete fold",
                enriched.safeMetadata().get(ExternalStats.STRIPE_LAST_INDEX_KEY)
            );
        }
    }

    public void testConcurrentDuplicateWholeFileContributionsFoldToOne() throws Exception {
        // N queries each contribute the SAME whole-file stats for one file simultaneously. Dedup plus
        // the per-path lock must yield the single row count, never N times it.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            long rows = 500L;
            int threads = 12;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            ExecutorService exec = Executors.newFixedThreadPool(threads);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            try {
                for (int i = 0; i < threads; i++) {
                    exec.submit(() -> {
                        try {
                            start.await();
                            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(wholeFileStats(mtime, "fp", rows))));
                        } catch (Throwable t) {
                            failure.compareAndSet(null, t);
                        } finally {
                            done.countDown();
                        }
                    });
                }
                start.countDown();
                assertTrue("contributions did not finish", done.await(30, java.util.concurrent.TimeUnit.SECONDS));
            } finally {
                exec.shutdown();
            }
            assertNull("reconcile threw under contention: " + failure.get(), failure.get());

            SchemaCacheEntry enriched = warm(service, key);
            assertEquals(
                "duplicate whole-file contributions must not sum",
                rows,
                enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    public void testConcurrentReadDuringStripeCommitsNeverSeesTornFold() throws Exception {
        // A reader polls the cache entry while committers add stripes. The whole-file row_count fold is
        // published only once the file is complete (stripes 0..K + EOF), and each commit re-puts the
        // entry's metadata as a whole map, so a concurrent reader must see either no row_count
        // (incomplete) or exactly the final sum — never a partial/torn intermediate.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            long grid = 100L;
            int stripes = 16;
            long rowsPerStripe = 10L;
            long expected = stripes * rowsPerStripe;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch committersDone = new CountDownLatch(stripes);
            AtomicBoolean stopReader = new AtomicBoolean(false);
            AtomicReference<Object> tornValue = new AtomicReference<>();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            ExecutorService exec = Executors.newFixedThreadPool(stripes + 1);
            try {
                exec.submit(() -> {
                    try {
                        start.await();
                        while (stopReader.get() == false) {
                            SchemaCacheEntry e = warm(service, key);
                            Object rc = e.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT);
                            if (rc != null && rc.equals(expected) == false) {
                                tornValue.compareAndSet(null, rc);
                            }
                        }
                    } catch (Throwable t) {
                        failure.compareAndSet(null, t);
                    }
                });
                for (int i = 0; i < stripes; i++) {
                    final int ordinal = i;
                    exec.submit(() -> {
                        try {
                            start.await();
                            long s = ordinal * grid;
                            boolean eof = ordinal == stripes - 1;
                            service.reconcileSourceStatsFromContributions(
                                Map.of(
                                    path,
                                    List.of(stripeFragment(mtime, "fp", rowsPerStripe, grid, ordinal, s, s + grid, true, true, eof))
                                )
                            );
                        } catch (Throwable t) {
                            failure.compareAndSet(null, t);
                        } finally {
                            committersDone.countDown();
                        }
                    });
                }
                start.countDown();
                assertTrue("commits did not finish", committersDone.await(30, java.util.concurrent.TimeUnit.SECONDS));
                stopReader.set(true);
            } finally {
                exec.shutdown();
            }
            assertNull("a thread threw under contention: " + failure.get(), failure.get());
            assertNull("reader saw a torn/partial row_count fold", tornValue.get());

            SchemaCacheEntry enriched = warm(service, key);
            assertEquals(expected, enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    public void testReconcileStripeCommitRequiresMatchingMtime() throws Exception {
        // A complete stripe whose mtime disagrees with the cached entry's key must not enrich it.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                1000L,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            service.reconcileSourceStatsFromContributions(
                Map.of(path, List.of(stripeFragment(999L, "fp", 100L, 1024L, 0, 0, 100, true, true, true)))
            );

            SchemaCacheEntry untouched = warm(service, key);
            assertEquals(
                "a stripe with a mismatched mtime must not enrich the entry",
                Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp"),
                untouched.safeMetadata()
            );
        }
    }

    public void testReconcileMixedStripedAndUnstripedNotCached() throws Exception {
        // One un-addressed fragment (a reader not yet emitting stripes) poisons the set: nothing
        // commits — a deterministic safe miss, never a guess.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            Map<String, Object> striped = stripeFragment(mtime, "fp", 40L, 1024L, 0, 0, 40, true, true, true);
            Map<String, Object> unstriped = coveredChunk(mtime, "fp", 60L, 40, 100, true);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(striped, unstriped)));

            SchemaCacheEntry untouched = warm(service, key);
            assertEquals(
                "mixed striped+unstriped fragments must leave the seeded entry untouched",
                Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp"),
                untouched.safeMetadata()
            );
        }
    }

    public void testReconcileUnstripedPartialsNotCached() throws Exception {
        // Coverage-stamped but NOT stripe-addressed fragments (older nodes, the seekable-parallel and
        // macro-split paths) are never cached — a deterministic safe miss, never a guess. This is the
        // v1 contract that replaced the old per-query whole-file tiling.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            Map<String, Object> partialA = coveredChunk(mtime, "fp", 40L, 0, 40, false);
            Map<String, Object> partialB = coveredChunk(mtime, "fp", 60L, 40, 100, true);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(partialA, partialB)));

            SchemaCacheEntry untouched = warm(service, key);
            assertEquals(
                "un-striped fragments must leave the seeded entry untouched",
                Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp"),
                untouched.safeMetadata()
            );
        }
    }

    public void testReconcileWholeFileWinsOverConcurrentPartials() throws Exception {
        // Mixed contribution kinds: WholeFile + StripeFragments for the same file. The whole-file read is
        // authoritative — its row count already covers every row — and fragments must not be
        // summed on top. Locks the reconciler's whole-file-first routing.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");

            Map<String, Object> wholeFile = wholeFileStats(mtime, "fp", 100L);
            Map<String, Object> partial = coveredChunk(mtime, "fp", 40L, 0, 40, true);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(partial, wholeFile)));

            SchemaCacheEntry enriched = warm(service, key);
            assertEquals(
                "whole-file read must win over partials, not 140L",
                100L,
                enriched.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    public void testReconcileWholeFileContributionsWithMismatchedMtimeIsASafeMiss() throws Exception {
        // Two data sources can hold different files under one object name -- two endpoints, one object key -- and
        // a query may now read both, because a read is keyed by its resource AND its configuration. A contribution
        // is addressed by its path string alone, so the two arrive as one list agreeing on both fingerprints and
        // differing on mtime. The merge cannot tell that from one file measured twice, so it refuses rather than
        // calling an ordinary query an invariant violation.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCacheWithReadConfig(service, key, path, "fp1", "config-own");

            Map<String, Object> first = wholeFileWithShape(mtime, "fp1", "config-own", 100L);
            Map<String, Object> second = wholeFileWithShape(mtime + 1, "fp1", "config-own", 100L);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(first, second)));

            SchemaCacheEntry entry = warm(service, key);
            assertFalse(
                "contributions that do not describe one read must not merge into one measurement",
                entry.safeMetadata().containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    public void testReconcileWholeFileContributionsWithMismatchedFingerprintIsASafeMiss() throws Exception {
        // A format-config disagreement between two whole-file contributions for one path is a legitimate plan:
        // external resolution keys a read by its resource AND its configuration, so two datasets over one file
        // that set a different delimiter or error policy are two reads whose resolved columns -- and so whose
        // read-config fingerprints -- can be identical.
        // Such a pair agrees on row count, mtime and read configuration, and differs only here. The merge refuses
        // it, exactly as it refuses two different read configurations.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCacheWithReadConfig(service, key, path, "fp1", "config-own");

            // Same mtime, same row count, same resolved read configuration; only the reader's own configuration differs.
            Map<String, Object> first = wholeFileWithShape(mtime, "fp1", "config-own", 100L);
            Map<String, Object> second = wholeFileWithShape(mtime, "fp2", "config-own", 100L);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(first, second)));

            SchemaCacheEntry entry = warm(service, key);
            assertFalse(
                "two reads configured differently must not merge into one measurement",
                entry.safeMetadata().containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService:DEBUG",
        reason = "the refusal is a debug line, and this asserts it names the gate that refused"
    )
    public void testReconcileWholeFileContributionsWithMismatchedRowCountIsASafeMiss() throws Exception {
        // The row-count half of the same input: two files under one object name that differ in length rather than
        // in timestamp. Refused for the same reason and in the same way, so neither disagreement can reach a merge
        // that would relabel one store's measurement as the other's.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCacheWithReadConfig(service, key, path, "fp1", "config-own");

            Map<String, Object> first = wholeFileWithShape(mtime, "fp1", "config-own", 100L);
            Map<String, Object> second = wholeFileWithShape(mtime, "fp1", "config-own", 101L);

            // The refusal names its gate: without it, a genuinely non-deterministic read of one file -- the same
            // store scanned twice, disagreeing -- is indistinguishable from the legitimate two-datasets case.
            try (MockLog mockLog = MockLog.capture(ExternalSourceCacheService.class)) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "the refused gate",
                        ExternalSourceCacheService.class.getCanonicalName(),
                        Level.DEBUG,
                        "*whole-file contributions for [" + path + "] disagree on [" + SourceStatisticsSerializer.STATS_ROW_COUNT + "]*"
                    )
                );
                service.reconcileSourceStatsFromContributions(Map.of(path, List.of(first, second)));
                mockLog.assertAllExpectationsMatched();
            }

            SchemaCacheEntry entry = warm(service, key);
            assertFalse(
                "contributions that do not describe one read must not merge into one measurement",
                entry.safeMetadata().containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService:DEBUG",
        reason = "the refusal is a debug line, and this asserts the resource it names carries no signature"
    )
    public void testTheRefusalDoesNotLogAPreSignedUrlsSignature() throws Exception {
        // The contribution is recorded under the storage location verbatim, query string included, so for an https
        // dataset the key the refusal names IS the credential. The gate the test above asserts passes either way,
        // because its path has no query string to lose.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String signature = "X-Amz-Signature=deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";
            String path = "https://bucket.s3.example.com/data/employees.csv?" + signature;
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCacheWithReadConfig(service, key, path, "fp1", "config-own");

            Map<String, Object> first = wholeFileWithShape(mtime, "fp1", "config-own", 100L);
            Map<String, Object> second = wholeFileWithShape(mtime, "fp1", "config-own", 101L);

            try (MockLog mockLog = MockLog.capture(ExternalSourceCacheService.class)) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "the refusal, naming the resource without its query string",
                        ExternalSourceCacheService.class.getCanonicalName(),
                        Level.DEBUG,
                        "*whole-file contributions for [https://bucket.s3.example.com/data/employees.csv] disagree*"
                    )
                );
                // Paired with the expectation above, so this cannot pass by the line never being logged at all.
                mockLog.addExpectation(
                    new MockLog.UnseenEventExpectation(
                        "no signature on any line",
                        ExternalSourceCacheService.class.getCanonicalName(),
                        Level.DEBUG,
                        "*" + signature + "*"
                    )
                );
                service.reconcileSourceStatsFromContributions(Map.of(path, List.of(first, second)));
                mockLog.assertAllExpectationsMatched();
            }
        }
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService:DEBUG",
        reason = "the refusal is a debug line, and this asserts it names the column without its extrema"
    )
    public void testTheRefusalDoesNotLogColumnExtrema() throws Exception {
        // A column minimum or maximum is a value out of the data itself, so the gate that refuses on one names the
        // column and stops there. The sibling gates above disagree on row counts, mtimes and fingerprints, none of
        // which is data, and those do name both sides.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCacheWithReadConfig(service, key, path, "fp1", "config-own");

            String minimum = "aaron.aaronson@example.com";
            String otherMinimum = "zoe.zimmerman@example.com";
            Map<String, Object> first = wholeFileWithShape(mtime, "fp1", "config-own", 100L);
            first.put(SourceStatisticsSerializer.columnMinKey("email"), minimum);
            Map<String, Object> second = wholeFileWithShape(mtime, "fp1", "config-own", 100L);
            second.put(SourceStatisticsSerializer.columnMinKey("email"), otherMinimum);

            try (MockLog mockLog = MockLog.capture(ExternalSourceCacheService.class)) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "the refusal, naming the column statistic",
                        ExternalSourceCacheService.class.getCanonicalName(),
                        Level.DEBUG,
                        "*disagree on column statistic [" + SourceStatisticsSerializer.columnMinKey("email") + "]*"
                    )
                );
                // Paired with the expectation above, so this cannot pass by the line never being logged at all.
                mockLog.addExpectation(
                    new MockLog.UnseenEventExpectation(
                        "neither extremum on any line",
                        ExternalSourceCacheService.class.getCanonicalName(),
                        Level.DEBUG,
                        "*" + minimum + "*"
                    )
                );
                mockLog.addExpectation(
                    new MockLog.UnseenEventExpectation(
                        "nor the other one",
                        ExternalSourceCacheService.class.getCanonicalName(),
                        Level.DEBUG,
                        "*" + otherMinimum + "*"
                    )
                );
                service.reconcileSourceStatsFromContributions(Map.of(path, List.of(first, second)));
                mockLog.assertAllExpectationsMatched();
            }
        }
    }

    public void testReconcileWholeFileContributionsWithDisagreeingColumnStatIsASafeMiss() throws Exception {
        // Equal row count and equal mtime do not establish one file: a replica copied with its timestamp preserved
        // measures the same rows under the same name and can still disagree on a column. So the last gate is
        // refused rather than asserted on too, and the first-wins putIfAbsent never decides which store's extrema
        // the other store's twin is served.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCacheWithReadConfig(service, key, path, "fp1", "config-own");

            Map<String, Object> first = wholeFileWithShape(mtime, "fp1", "config-own", 100L);
            first.put(SourceStatisticsSerializer.columnNullCountKey("id"), 0L);

            Map<String, Object> second = wholeFileWithShape(mtime, "fp1", "config-own", 100L);
            second.put(SourceStatisticsSerializer.columnNullCountKey("id"), 5L);

            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(first, second)));

            SchemaCacheEntry entry = warm(service, key);
            assertFalse(
                "contributions that do not describe one read must not merge into one measurement",
                entry.safeMetadata().containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    /**
     * The secret identity is a digest of what the provider declares secret, and the name that broke the old
     * mechanism is covered by construction. {@code session_token} was absent from the seven-name list this
     * replaced, so two roles over one bucket addressed one listing; here the set is the argument, and a field
     * the configuration declares is in it whether or not anyone remembered to add it.
     */
    public void testSecretIdentityDistinguishesCredentialsAndCarriesNone() {
        Set<String> declared = Set.of("access_key", "secret_key", "session_token");
        String reader = Configured.secretIdentityOf(Map.of("access_key", "k1", "secret_key", "s1", "session_token", "READER"), declared);
        String auditor = Configured.secretIdentityOf(Map.of("access_key", "k1", "secret_key", "s1", "session_token", "AUDITOR"), declared);
        String again = Configured.secretIdentityOf(Map.of("access_key", "k1", "secret_key", "s1", "session_token", "READER"), declared);

        assertNotEquals("a session token must move the secret identity", reader, auditor);
        assertEquals("the same credentials must derive the same secret identity", reader, again);
        assertFalse("a secret must not survive into a cache key", reader.contains("READER"));
        assertFalse("a secret must not survive into a cache key", reader.contains("s1"));

        assertEquals(
            "a config carrying no declared secret has no secret identity",
            "",
            Configured.secretIdentityOf(Map.of("format", "parquet"), declared)
        );
        assertEquals(
            "a provider that declares no secrets has no secret identity",
            "",
            Configured.secretIdentityOf(Map.of("access_key", "k1"), Set.of())
        );
    }

    // --- dataset-level aggregate (warm COUNT(*) survival independent of per-file entries) ---

    private static DatasetAggregateKey datasetKey() {
        return DatasetAggregateKey.of(
            "s3://bucket/data/*.csv",
            new FileSetFingerprint(111, 222),
            TestDatasetIdentities.identity("csv", "", Map.of("format", "csv"))
        );
    }

    public void testDatasetAggregateRoundtrip() {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            DatasetAggregateKey key = datasetKey();
            assertNull("miss before put", service.getDatasetAggregate(key));
            service.putDatasetAggregate(key, 123L);
            Map<String, Object> served = service.getDatasetAggregate(key);
            assertNotNull(served);
            assertEquals(123L, served.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            // Row-count-only contract: the aggregate must never carry per-column stats, so a warm
            // MIN/MAX can never be served from it (it would skip type normalization).
            assertEquals(1, served.size());
            // Neither hit nor miss is counted get-side: every resolve prefetches, including healthy warm
            // resolves that never need the aggregate. Both counters are resolver-driven at the serve
            // decision (needed-and-present / needed-and-absent), so they share a denominator.
            Map<String, Object> usage = service.usageStats();
            assertEquals(0L, usage.get("dataset_aggregate.hits"));
            assertEquals(0L, usage.get("dataset_aggregate.misses"));
            service.recordDatasetAggregateHit();
            service.recordDatasetAggregateMiss();
            Map<String, Object> after = service.usageStats();
            assertEquals(1L, after.get("dataset_aggregate.hits"));
            assertEquals(1L, after.get("dataset_aggregate.misses"));
        }
    }

    /**
     * The headline fix, red on the shared-cache parent: a dataset aggregate lives in its OWN cache, so
     * churning the per-file schema cache far past its budget cannot evict it. On the parent both populations
     * shared one budget, so this churn evicted the aggregate and the warm dataset COUNT re-scanned.
     */
    public void testDatasetAggregateSurvivesPerFileCacheEviction() throws Exception {
        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "512kb") // small: a burst of per-file entries overflows the schema slice
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings)) {
            DatasetAggregateKey dsKey = datasetKey();
            service.putDatasetAggregate(dsKey, 42L);
            assertNotNull("aggregate present right after put", service.getDatasetAggregate(dsKey));
            assertEquals(1, service.usageStats().get("dataset_aggregate_cache.count"));

            // Churn the per-file schema cache far past its budget.
            for (int i = 0; i < 3000; i++) {
                SchemaCacheKey k = SchemaCacheKey.build(
                    "s3://bucket/data/file" + i + ".csv",
                    1000L + i,
                    TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                    false
                );
                service.getOrComputeSchema(k, kk -> testSchemaEntry());
            }
            // The per-file cache evicted heavily; the dataset aggregate, in its own store, is untouched.
            assertThat("per-file cache must have evicted under the churn", service.schemaCache().count(), lessThan(3000));
            Map<String, Object> served = service.getDatasetAggregate(dsKey);
            assertNotNull("dataset aggregate must survive per-file churn — it has its own cache", served);
            assertEquals(42L, served.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /**
     * B1: {@code esql.source.cache.schema.ttl} shipped in released versions, so it must stay REGISTERED — a
     * node carrying it in {@code elasticsearch.yml} would fail startup on an unregistered setting. It is now
     * a deprecated no-op: wired to nothing, ignored. It now has an {@code esql.external.cache.*} counterpart,
     * {@code esql.external.cache.schema.ttl}, which deliberately does NOT inherit this key's value the way the
     * other pre-rename keys do (see {@link #testRenamedCacheKeysResolveThroughDeprecatedOldKeys}): this one
     * shipped documented as ignored, so a cluster may carry a value for it that nobody expects to be live.
     */
    public void testDeprecatedSchemaTtlSettingStaysRegisteredAndInert() throws Exception {
        assertTrue(
            "schema.ttl must stay registered (deprecated no-op) so upgrades don't fail startup",
            ExternalSourceCacheSettings.settings().stream().anyMatch(s -> s.getKey().equals("esql.source.cache.schema.ttl"))
        );
        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.source.cache.schema.ttl", "5m") // carried over from an earlier version
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings)) {
            SchemaCacheKey key = SchemaCacheKey.build(
                "s3://bucket/f.parquet",
                1000L,
                TestDatasetIdentities.identity(".parquet", "", Map.of()),
                false
            );
            service.getOrComputeSchema(key, k -> testSchemaEntry());
            assertEquals(1, service.usageStats().get("schema_cache.count"));
        }
        assertEquals(
            "the live key must not inherit the deprecated one's value: that key shipped documented as ignored",
            TimeValue.timeValueMinutes(20),
            ExternalSourceCacheSettings.SCHEMA_TTL.get(settings)
        );
    }

    /**
     * The pre-rename {@code esql.source.cache.*} keys shipped in released versions, so they stay registered
     * as deprecated fallbacks of the unified {@code esql.external.cache.*} keys: a node carrying the old
     * spelling in {@code elasticsearch.yml} still starts, the value still takes effect through the fallback,
     * and reading it emits a deprecation warning. When both spellings are present, the new key wins.
     */
    public void testRenamedCacheKeysResolveThroughDeprecatedOldKeys() {
        for (String oldKey : List.of("esql.source.cache.size", "esql.source.cache.enabled", "esql.source.cache.listing.ttl")) {
            assertTrue(
                oldKey + " must stay registered (deprecated fallback) so upgrades don't fail startup",
                ExternalSourceCacheSettings.settings().stream().anyMatch(s -> s.getKey().equals(oldKey))
            );
        }
        Settings oldSpelling = Settings.builder()
            .put("esql.source.cache.size", "10mb")
            .put("esql.source.cache.enabled", false)
            .put("esql.source.cache.listing.ttl", "45s")
            .build();
        assertEquals(ByteSizeValue.ofMb(10), ExternalSourceCacheSettings.CACHE_SIZE.get(oldSpelling));
        assertFalse(ExternalSourceCacheSettings.CACHE_ENABLED.get(oldSpelling));
        assertEquals(TimeValue.timeValueSeconds(45), ExternalSourceCacheSettings.LISTING_TTL.get(oldSpelling));

        Settings bothSpellings = Settings.builder().put("esql.source.cache.size", "10mb").put("esql.external.cache.size", "20mb").build();
        assertEquals(
            "the new key wins over its fallback",
            ByteSizeValue.ofMb(20),
            ExternalSourceCacheSettings.CACHE_SIZE.get(bothSpellings)
        );

        // The old enabled key is deliberately NOT dynamic: the live consumer observes the new key only, and a
        // dynamic update through the old key must be rejected with a clear error instead of silently ignored.
        assertTrue(ExternalSourceCacheSettings.CACHE_ENABLED.isDynamic());
        assertFalse(ExternalSourceCacheSettings.CACHE_ENABLED_OLD.isDynamic());

        assertSettingDeprecationsAndWarnings(
            new Setting<?>[] {
                ExternalSourceCacheSettings.CACHE_SIZE_OLD,
                ExternalSourceCacheSettings.CACHE_ENABLED_OLD,
                ExternalSourceCacheSettings.LISTING_TTL_OLD }
        );
    }

    public void testPendingDatasetAggregateRefusedWhenSingleGlobExceedsPathBudget() {
        // A single glob whose file count exceeds the whole registry's path budget is refused up front
        // (safe-miss) — never registered, so it cannot pin the heap. Observable via the pending gauge.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            int overBudget = 65_536 + 1;
            Map<String, Long> paths = new LinkedHashMap<>();
            for (int i = 0; i < overBudget; i++) {
                paths.put("s3://bucket/data/f" + i + ".csv", (long) i);
            }
            service.registerPendingDatasetAggregate(
                datasetKey(),
                paths,
                overBudget,
                "fp",
                Map.of(),
                Map.of(),
                "csv",
                "s3://bucket/data/*.csv"
            );
            assertEquals("an over-budget glob registers no promise", 0, service.usageStats().get("dataset_aggregate.pending"));
        }
    }

    public void testPendingDatasetAggregateRegistryEvictsWhenTotalPathBudgetExceeded() {
        // Cross-descriptor path budget: many mid-size globs whose stored paths sum past the budget must
        // evict the oldest descriptors (not just the count bound), keeping total stored paths in check.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            int pathsPerGlob = 2_000; // 33 * 2000 = 66000 > 65536, so the count bound (64) is not what trips
            int globs = 33;
            for (int g = 0; g < globs; g++) {
                Map<String, Long> paths = new LinkedHashMap<>();
                for (int i = 0; i < pathsPerGlob; i++) {
                    paths.put("s3://bucket/g" + g + "/f" + i + ".csv", (long) i);
                }
                DatasetAggregateKey key = DatasetAggregateKey.of(
                    "s3://bucket/g" + g + "/*.csv",
                    new FileSetFingerprint(g, g),
                    TestDatasetIdentities.identity("csv", "", Map.of("format", "csv"))
                );
                service.registerPendingDatasetAggregate(
                    key,
                    paths,
                    pathsPerGlob,
                    "fp",
                    Map.of(),
                    Map.of(),
                    "csv",
                    "s3://bucket/g" + g + "/*.csv"
                );
            }
            int pending = (Integer) service.usageStats().get("dataset_aggregate.pending");
            // Well under the count bound (64), so the path budget is what evicted, deterministically:
            // 33 * 2000 = 66000 > 65536, dropping the single oldest descriptor (2000 paths) brings it to
            // 64000 <= 65536, so exactly 32 survive. Pin the count to catch an eviction-order regression.
            assertEquals(globs - 1, pending);
        }
    }

    public void testReconcileNeverOverwritesDatasetAggregateRowCount() {
        // Enforcement test for the dataset-marker exclusion in matchesContribution. A dataset-aggregate
        // entry holds a WHOLE-SET row count. Here a stray contribution is crafted to match its key on
        // EVERY other axis — same glob path, mtime 0, and (like the entry) no config fingerprint — so the
        // isDatasetAggregate() marker guard is the ONLY thing that excludes it. Without that guard the
        // reconcile would enrich the entry and overwrite the whole-set 100 with the contribution's 42.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String glob = "s3://bucket/data/*.csv";
            DatasetAggregateKey key = DatasetAggregateKey.of(
                glob,
                new FileSetFingerprint(1, 2),
                TestDatasetIdentities.identity("csv", "", Map.of("format", "csv"))
            );
            service.putDatasetAggregate(key, 100L);

            Map<String, Object> strayContribution = new LinkedHashMap<>();
            strayContribution.put(ExternalStats.MTIME_MILLIS_KEY, 0L); // matches the dataset key's mtime
            strayContribution.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 42L);
            // No CONFIG_FINGERPRINT_KEY: matches the dataset entry's absent fingerprint too.
            service.reconcileSourceStats(Map.of(glob, strayContribution));

            Map<String, Object> served = service.getDatasetAggregate(key);
            assertNotNull(served);
            assertEquals(
                "the dataset aggregate's whole-set count must be untouched",
                100L,
                served.get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    public void testPendingDatasetAggregateFulfilledByWholeFileReconcile() {
        // The cold-scan flow: resolve registers the promise (per-file aggregate incomplete), the scan's
        // reconcile proves every file whole-file complete, and the dataset aggregate materializes so the
        // FIRST warm query survives per-file entry loss.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "s3://bucket/data/a.csv";
            String pathB = "s3://bucket/data/b.csv";
            DatasetAggregateKey key = datasetKey();
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, 1000L, pathB, 2000L),
                2,
                "fp",
                Map.of(),
                Map.of(),
                "csv",
                "s3://bucket/data/*.csv"
            );
            assertNull("promise alone must not serve", service.getDatasetAggregate(key));

            service.reconcileSourceStatsFromContributions(
                Map.of(pathA, List.of(wholeFileStats(1000L, "fp", 100L)), pathB, List.of(wholeFileStats(2000L, "fp", 200L)))
            );

            Map<String, Object> served = service.getDatasetAggregate(key);
            assertNotNull("fully covered promise must materialize", served);
            assertEquals(300L, served.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    public void testPendingDatasetAggregateFulfilledByStripeFoldReconcile() throws Exception {
        // Same promise, but the files arrive as stripe fragments (the parallel-parse path): fulfillment
        // must ride the committed whole-file FOLD, which requires a matching schema entry per file.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "file:///data/a.ndjson";
            String pathB = "file:///data/b.ndjson";
            long mtime = 1000L;
            seedSchemaCache(
                service,
                SchemaCacheKey.build(pathA, mtime, TestDatasetIdentities.identity(".ndjson", "", Map.of("format", "ndjson")), false),
                pathA,
                "fp"
            );
            seedSchemaCache(
                service,
                SchemaCacheKey.build(pathB, mtime, TestDatasetIdentities.identity(".ndjson", "", Map.of("format", "ndjson")), false),
                pathB,
                "fp"
            );
            DatasetAggregateKey key = datasetKey();
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, mtime, pathB, mtime),
                2,
                "fp",
                Map.of(),
                Map.of(),
                "ndjson",
                "file:///data/*.ndjson"
            );

            service.reconcileSourceStatsFromContributions(
                Map.of(
                    pathA,
                    List.of(stripeFragment(mtime, "fp", 40L, 64L, 0L, 0L, 30L, true, true, true)),
                    pathB,
                    List.of(stripeFragment(mtime, "fp", 60L, 64L, 0L, 0L, 30L, true, true, true))
                )
            );

            Map<String, Object> served = service.getDatasetAggregate(key);
            assertNotNull("stripe folds reaching whole-file completeness must fulfill the promise", served);
            assertEquals(100L, served.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    public void testPendingDatasetAggregateFulfilledByDirectDeltaFoldWithNoSeededEntry() {
        // The eviction-pressure variant of the stripe-fold fulfillment: the files' schema entries are
        // NOT in the cache at reconcile time (exactly the LRU pressure the dataset aggregate exists
        // for), so the entry-side commitStripeDelta fold cannot run. Fulfillment must ride the direct
        // per-query delta fold (foldQueryDeltaStripes) — proving the dataset promise does not depend
        // on per-file cache survival.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "file:///data/a.ndjson";
            String pathB = "file:///data/b.ndjson";
            long mtime = 1000L;
            DatasetAggregateKey key = datasetKey();
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, mtime, pathB, mtime),
                2,
                "fp",
                Map.of(),
                Map.of(),
                "ndjson",
                "file:///data/*.ndjson"
            );

            service.reconcileSourceStatsFromContributions(
                Map.of(
                    pathA,
                    List.of(stripeFragment(mtime, "fp", 40L, 64L, 0L, 0L, 30L, true, true, true)),
                    pathB,
                    List.of(stripeFragment(mtime, "fp", 60L, 64L, 0L, 0L, 30L, true, true, true))
                )
            );

            Map<String, Object> served = service.getDatasetAggregate(key);
            assertNotNull("a whole-file-complete delta must fulfill the promise without a cached schema entry", served);
            assertEquals(100L, served.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    public void testPendingDatasetAggregateUnfulfilledByPoisonedFile() {
        // The poison negative: one file's scan did not complete cleanly. Its contributions are
        // discarded, the promise stays unfulfilled, and the warm query re-scans (correct-or-miss) —
        // materializing the sum anyway would serve an under-count.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "s3://bucket/data/a.csv";
            String pathB = "s3://bucket/data/b.csv";
            DatasetAggregateKey key = datasetKey();
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, 1000L, pathB, 2000L),
                2,
                "fp",
                Map.of(),
                Map.of(),
                "csv",
                "s3://bucket/data/*.csv"
            );

            Map<String, Object> poison = new LinkedHashMap<>();
            poison.put(ExternalStats.CHUNK_HAD_ERRORS_KEY, Boolean.TRUE);
            service.reconcileSourceStatsFromContributions(
                Map.of(pathA, List.of(wholeFileStats(1000L, "fp", 100L)), pathB, List.of(wholeFileStats(2000L, "fp", 200L), poison))
            );

            assertNull("a poisoned file must leave the promise unfulfilled", service.getDatasetAggregate(key));
        }
    }

    public void testPendingDatasetAggregateUnfulfilledOnMtimeMismatch() {
        // A file modified between the resolve's listing and the scan describes a DIFFERENT file
        // version; summing it under the promised listing identity would bind a wrong count to the key.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "s3://bucket/data/a.csv";
            String pathB = "s3://bucket/data/b.csv";
            DatasetAggregateKey key = datasetKey();
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, 1000L, pathB, 2000L),
                2,
                "fp",
                Map.of(),
                Map.of(),
                "csv",
                "s3://bucket/data/*.csv"
            );

            service.reconcileSourceStatsFromContributions(
                Map.of(pathA, List.of(wholeFileStats(1000L, "fp", 100L)), pathB, List.of(wholeFileStats(2001L, "fp", 200L)))
            );

            assertNull(service.getDatasetAggregate(key));
        }
    }

    public void testPendingDatasetAggregateUnfulfilledOnFingerprintMismatch() {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "s3://bucket/data/a.csv";
            String pathB = "s3://bucket/data/b.csv";
            DatasetAggregateKey key = datasetKey();
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, 1000L, pathB, 2000L),
                2,
                "fp",
                Map.of(),
                Map.of(),
                "csv",
                "s3://bucket/data/*.csv"
            );

            service.reconcileSourceStatsFromContributions(
                Map.of(pathA, List.of(wholeFileStats(1000L, "fp", 100L)), pathB, List.of(wholeFileStats(2000L, "other-fp", 200L)))
            );

            assertNull(service.getDatasetAggregate(key));
        }
    }

    public void testPendingDatasetAggregateUnfulfilledOnPartialCoverage() {
        // All-or-nothing at the dataset level: a reconcile covering only some of the promised files
        // must not materialize a partial sum.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "s3://bucket/data/a.csv";
            String pathB = "s3://bucket/data/b.csv";
            DatasetAggregateKey key = datasetKey();
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, 1000L, pathB, 2000L),
                2,
                "fp",
                Map.of(),
                Map.of(),
                "csv",
                "s3://bucket/data/*.csv"
            );

            service.reconcileSourceStatsFromContributions(Map.of(pathA, List.of(wholeFileStats(1000L, "fp", 100L))));

            assertNull(service.getDatasetAggregate(key));
        }
    }

    public void testPendingDatasetAggregateRegistryBoundDropsOldest() {
        // The registry is bounded; overflowing it drops the OLDEST promise, whose later fulfillment
        // must then be a no-op (safe-miss: that dataset's first warm query re-scans).
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "s3://bucket/data/a.csv";
            String pathB = "s3://bucket/data/b.csv";
            Map<String, Long> paths = Map.of(pathA, 1000L, pathB, 2000L);
            DatasetAggregateKey oldest = DatasetAggregateKey.of(
                "g0",
                new FileSetFingerprint(0, 0),
                TestDatasetIdentities.identity("csv", "", Map.of())
            );
            service.registerPendingDatasetAggregate(oldest, paths, 2, "fp", Map.of(), Map.of(), "csv", "g0");
            for (int i = 1; i <= 64; i++) {
                DatasetAggregateKey k = DatasetAggregateKey.of(
                    "g" + i,
                    new FileSetFingerprint(i, i),
                    TestDatasetIdentities.identity("csv", "", Map.of())
                );
                service.registerPendingDatasetAggregate(k, paths, 2, "fp", Map.of(), Map.of(), "csv", "g" + i);
            }

            service.reconcileSourceStatsFromContributions(
                Map.of(pathA, List.of(wholeFileStats(1000L, "fp", 100L)), pathB, List.of(wholeFileStats(2000L, "fp", 200L)))
            );

            assertNull("evicted oldest promise must not materialize", service.getDatasetAggregate(oldest));
            DatasetAggregateKey newest = DatasetAggregateKey.of(
                "g64",
                new FileSetFingerprint(64, 64),
                TestDatasetIdentities.identity("csv", "", Map.of())
            );
            Map<String, Object> served = service.getDatasetAggregate(newest);
            assertNotNull("surviving promise must materialize", served);
            assertEquals(300L, served.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    public void testPendingDatasetAggregateSingleFileRefused() {
        // Single-file sources never take the multi-file aggregate rail (their per-file entry IS the
        // dataset), so a one-path promise is refused at registration.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "s3://bucket/data/a.csv";
            DatasetAggregateKey key = datasetKey();
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, 1000L),
                1,
                "fp",
                Map.of(),
                Map.of(),
                "csv",
                "s3://bucket/data/*.csv"
            );
            service.reconcileSourceStatsFromContributions(Map.of(pathA, List.of(wholeFileStats(1000L, "fp", 100L))));
            assertNull(service.getDatasetAggregate(key));
        }
    }

    public void testPendingDatasetAggregateRefusedOnDuplicateListingPaths() {
        // A comma-separated source list can name the same file twice; the scan then counts its rows
        // TWICE (multiset), but the promise's path map deduplicates — a unique-path sum would publish
        // an undercount relative to the scan. Registration must be refused when the unique-path count
        // disagrees with the listing's file count, keeping the dataset on the re-scan path.
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "s3://bucket/data/a.csv";
            String pathB = "s3://bucket/data/b.csv";
            DatasetAggregateKey key = datasetKey();
            // 3 listed files (b.csv listed twice) but only 2 unique paths.
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, 1000L, pathB, 2000L),
                3,
                "fp",
                Map.of(),
                Map.of(),
                "csv",
                "dup-glob"
            );

            service.reconcileSourceStatsFromContributions(
                Map.of(pathA, List.of(wholeFileStats(1000L, "fp", 100L)), pathB, List.of(wholeFileStats(2000L, "fp", 200L)))
            );

            assertNull("a deduplicating promise over a multiset listing must be refused", service.getDatasetAggregate(key));
        }
    }

    public void testPendingDatasetAggregateFulfilledAcrossSlowScan() throws Exception {
        // The promise is registered BEFORE the scan and fulfilled AFTER it. Its horizon is a fixed,
        // cache-independent constant (PENDING_DATASET_AGGREGATE_TTL_NANOS), so a scan that spans a long
        // gap still fulfills. (This survives the removal of the schema TTL: the caches no longer expire on
        // a clock at all, and the dataset aggregate lands in its own dedicated store.)
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String pathA = "s3://bucket/data/a.csv";
            String pathB = "s3://bucket/data/b.csv";
            DatasetAggregateKey key = datasetKey();
            service.registerPendingDatasetAggregate(
                key,
                Map.of(pathA, 1000L, pathB, 2000L),
                2,
                "fp",
                Map.of(),
                Map.of(),
                "csv",
                "slow-scan-glob"
            );

            Thread.sleep(200); // stand in for a multi-minute cold scan between register and fulfill

            service.reconcileSourceStatsFromContributions(
                Map.of(pathA, List.of(wholeFileStats(1000L, "fp", 100L)), pathB, List.of(wholeFileStats(2000L, "fp", 200L)))
            );

            Map<String, Object> served = service.getDatasetAggregate(key);
            assertNotNull("a promise must be fulfilled after a slow scan", served);
            assertEquals(300L, served.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    // --- test helpers ---

    /**
     * The stripe fold's identity disjunction, all three arms. Fragments arrive over the wire from data nodes, so the
     * coordinator cannot assume a path's contributions describe one consistent read: the file may have been modified
     * between sibling scans, the config may have changed mid-flight, or two branches of one query may resolve
     * different read configurations. Folding disagreeing fragments would attribute one read's records to another's
     * measurement. No existing test puts two DISAGREEING fragments in a single contribution list -- the whole-file
     * rail and the two-reconcile-call tests both miss this arm.
     */
    public void testMtimeMismatchInsideFoldBails() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                1000L,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");
            Map<String, Object> first = stripeFragment(1000L, "fp", 100L, 1024L, 0, 0, 100, true, true, false);
            Map<String, Object> second = stripeFragment(2000L, "fp", 50L, 1024L, 1, 1024, 1100, true, true, true);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(first, second)));
            assertStripeFoldCommittedNothing(service, key);
        }
    }

    public void testFingerprintMismatchInsideFoldBails() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                1000L,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");
            Map<String, Object> first = stripeFragment(1000L, "fp", 100L, 1024L, 0, 0, 100, true, true, false);
            Map<String, Object> second = stripeFragment(1000L, "other", 50L, 1024L, 1, 1024, 1100, true, true, true);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(first, second)));
            assertStripeFoldCommittedNothing(service, key);
        }
    }

    /**
     * The read-configuration arm. The entry is seeded carrying {@code rcA} deliberately: with an unstamped entry the
     * entry-level read-configuration gate in applyStripeDelta refuses the delta first and this test passes even with
     * the fold's own arm disabled -- measured, so the seeding is what makes it discriminate.
     */
    public void testReadConfigMismatchInsideFoldBails() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                1000L,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCacheWithReadConfig(service, key, path, "fp", "rcA");
            Map<String, Object> first = stripeFragment(1000L, "fp", 100L, 1024L, 0, 0, 100, true, true, false);
            first.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "rcA");
            Map<String, Object> second = stripeFragment(1000L, "fp", 50L, 1024L, 1, 1024, 1100, true, true, true);
            second.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "rcB");
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(first, second)));
            assertStripeFoldCommittedNothing(service, key);
        }
    }

    /** Two fragments tiled on different stripe grids describe incomparable coverage: bail rather than guess. */
    public void testMixedStripeGridsBail() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                1000L,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");
            Map<String, Object> first = stripeFragment(1000L, "fp", 100L, 1024L, 0, 0, 100, true, true, true);
            Map<String, Object> second = stripeFragment(1000L, "fp", 200L, 2048L, 0, 0, 200, true, true, true);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(first, second)));
            assertStripeFoldCommittedNothing(service, key);
        }
    }

    /**
     * A zero-length fragment that does not close its stripe advances the cover walk nowhere. Accepting it would
     * either loop or, worse, commit a stripe the query never fully observed.
     */
    public void testNonAdvancingFragmentBails() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                1000L,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");
            Map<String, Object> stalled = stripeFragment(1000L, "fp", 7L, 1024L, 0, 0, 0, true, false, false);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(stalled)));
            assertStripeFoldCommittedNothing(service, key);
        }
    }

    /**
     * A delta carrying no mtime has no freshness key, so nothing could ever invalidate what it commits. The key here
     * is itself built at mtime -1 (the file's mtime was unknown at resolve): without the guard the freshness match
     * succeeds (-1 == -1) and the stats stick forever.
     */
    public void testDeltaWithoutMtimeIsNotCommitted() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                -1L,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");
            Map<String, Object> fragment = stripeFragment(1000L, "fp", 100L, 1024L, 0, 0, 100, true, true, true);
            fragment.remove(ExternalStats.MTIME_MILLIS_KEY);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(fragment)));
            assertStripeFoldCommittedNothing(service, key);
        }
    }

    /**
     * A fragment in the cover chain that carries no row count leaves the stripe's total unknowable: safe-miss.
     * <p>
     * Read this one as a contract pin rather than as a proven discriminator. Both guards it walks are
     * null-propagation, so the mutations that would remove them throw inside the reconcile instead of committing a
     * wrong stat -- the test goes red either way, which means red does not isolate the guard. The six fold tests
     * above were each mutation-proven against the specific branch they defend; this one was not, and says so.
     */
    public void testStatsLessFragmentInChainSafeMisses() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/employees.csv";
            SchemaCacheKey key = SchemaCacheKey.build(
                path,
                1000L,
                TestDatasetIdentities.identity(".csv", "", Map.of("format", "csv")),
                false
            );
            seedSchemaCache(service, key, path, "fp");
            Map<String, Object> head = stripeFragment(1000L, "fp", 40L, 1024L, 0, 0, 40, true, false, false);
            Map<String, Object> tail = stripeFragment(1000L, "fp", 0L, 1024L, 0, 40, 100, false, true, true);
            tail.remove(SourceStatisticsSerializer.STATS_ROW_COUNT);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(head, tail)));
            assertStripeFoldCommittedNothing(service, key);
        }
    }

    /** Neither the whole-file fold nor any individual stripe may reach the entry. */
    private static void assertStripeFoldCommittedNothing(ExternalSourceCacheService service, SchemaCacheKey key) throws Exception {
        SchemaCacheEntry entry = warm(service, key);
        assertNull("no whole-file fold may commit", entry.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertNull("stripe 0 must not commit", entry.safeMetadata().get(ExternalStats.STRIPE_ENTRY_PREFIX + "0"));
        assertNull("stripe 1 must not commit", entry.safeMetadata().get(ExternalStats.STRIPE_ENTRY_PREFIX + "1"));
    }

    /**
     * The licensed branch files the rest of the harvest too. Under a strict error policy the producer licenses the
     * physical row count to cross read configurations, so the admission is PARTIAL: the count enriches the schema
     * record and the per-column extrema measured under the other read used to go nowhere. That is the default error
     * mode, so the extrema of any file read at another file's schema never warmed on it.
     */
    public void testALicensedHarvestStillFilesItsExtremaUnderItsOwnRead() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(path, mtime, TestDatasetIdentities.identity(".csv", "id", Map.of()), false);
            List<DatasetField> schema = List.of(datasetColumn("a", DataType.LONG, true));
            service.getOrComputeSchema(
                key,
                k -> SchemaCacheEntry.from(
                    schema,
                    "csv",
                    path,
                    Map.of(
                        ExternalStats.CONFIG_FINGERPRINT_KEY,
                        "fp",
                        ExternalStats.MTIME_MILLIS_KEY,
                        mtime,
                        ExternalStats.READ_CONFIG_FINGERPRINT_KEY,
                        "read-own"
                    ),
                    Map.of()
                )
            );

            Map<String, Object> harvest = new LinkedHashMap<>();
            harvest.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            harvest.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
            harvest.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "read-anchor");
            harvest.put(ExternalStats.ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY, ExternalStats.ROW_COUNT_LICENCE);
            harvest.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
            harvest.put(SourceStatisticsSerializer.STATS_COL_PREFIX + "a.max", 7L);
            service.reconcileSourceStats(Map.of(path, harvest));

            SchemaCacheEntry schemaRecord = warm(service, key);
            assertEquals(
                "the licence admits the count, as before, now at the record's own read address",
                100L,
                schemaRecord.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
            assertNull(
                "and admits nothing else onto it",
                schemaRecord.safeMetadata().get(SourceStatisticsSerializer.STATS_COL_PREFIX + "a.max")
            );

            Map<String, Object> statsRecord = service.getStatistics(StatisticsKey.of(key, "read-anchor"));
            assertNotNull("the extrema the licence did not admit must be filed under the read that measured them", statsRecord);
            assertEquals(7L, statsRecord.get(SourceStatisticsSerializer.STATS_COL_PREFIX + "a.max"));
        }
    }

    /**
     * The same, under a LENIENT error policy. The error mode reaches this layer as one flag: the producer sets
     * {@code ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY} from {@code errorPolicy.isStrict()}, so {@code fail_fast} licenses
     * the count to cross and {@code skip_row}/{@code null_field} license nothing — under a lenient policy a row can
     * disappear, so even the count is a property of the read. Both shapes must file the harvest under its own read;
     * only what the schema record additionally accepts differs.
     */
    public void testAnUnlicensedHarvestFilesEverythingUnderItsOwnRead() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(path, mtime, TestDatasetIdentities.identity(".csv", "id", Map.of()), false);
            List<DatasetField> schema = List.of(datasetColumn("a", DataType.LONG, true));
            service.getOrComputeSchema(
                key,
                k -> SchemaCacheEntry.from(
                    schema,
                    "csv",
                    path,
                    Map.of(
                        ExternalStats.CONFIG_FINGERPRINT_KEY,
                        "fp",
                        ExternalStats.MTIME_MILLIS_KEY,
                        mtime,
                        ExternalStats.READ_CONFIG_FINGERPRINT_KEY,
                        "read-own"
                    ),
                    Map.of()
                )
            );

            Map<String, Object> harvest = new LinkedHashMap<>();
            harvest.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            harvest.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
            harvest.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "read-anchor");
            // No licence: a lenient policy can drop a row, so not even the count crosses.
            harvest.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
            harvest.put(SourceStatisticsSerializer.STATS_COL_PREFIX + "a.max", 7L);
            service.reconcileSourceStats(Map.of(path, harvest));

            SchemaCacheEntry schemaRecord = warm(service, key);
            assertNull(
                "without the licence the schema record takes nothing from another read",
                schemaRecord.safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );

            Map<String, Object> statsRecord = service.getStatistics(StatisticsKey.of(key, "read-anchor"));
            assertNotNull("and the whole harvest is filed under the read that measured it", statsRecord);
            assertEquals(100L, statsRecord.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals(7L, statsRecord.get(SourceStatisticsSerializer.STATS_COL_PREFIX + "a.max"));
        }
    }

    /**
     * A statistics record accumulates across queries rather than being replaced. Different cold queries harvest
     * different columns under PROJECTED scope, so a harvest of MIN(a) followed by one of MIN(b) must leave both:
     * if the second replaces the first, a divergent file queried with alternating projections re-reads every
     * time, which is the cost this addressing exists to remove. The schema-record arm accumulates by copying its
     * own metadata first; this pins that the read-addressed arm does too.
     * <p>
     * Inject the defect by having {@code ExternalSourceCacheService#fileStatistics} start from an empty map
     * instead of the record already at the address: column a is gone after the second harvest and the first
     * assertion turns red.
     */
    /**
     * The statistics store takes no clock. A measurement stays readable after the schema record beside it has
     * expired, because its own address does not move. Give that store the schema interval and this goes red.
     */
    public void testAMeasurementOutlivesTheSchemaRecordBesideIt() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(withSchemaTtl("1ms"))) {
            String path = "file:///data/counted.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(path, mtime, TestDatasetIdentities.identity(".csv", "id", Map.of()), false);
            service.getOrComputeSchema(
                key,
                k -> SchemaCacheEntry.from(
                    List.of(datasetColumn("a", DataType.LONG, true)),
                    "csv",
                    path,
                    Map.of(
                        ExternalStats.CONFIG_FINGERPRINT_KEY,
                        "fp",
                        ExternalStats.MTIME_MILLIS_KEY,
                        mtime,
                        ExternalStats.READ_CONFIG_FINGERPRINT_KEY,
                        "own"
                    ),
                    Map.of()
                )
            );

            Map<String, Object> harvest = new LinkedHashMap<>();
            harvest.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            harvest.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
            harvest.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "own");
            harvest.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 5L);
            service.reconcileSourceStats(Map.of(path, harvest));
            assertNotNull("the harvest must be readable to begin with", service.getStatistics(StatisticsKey.of(key, "own")));

            assertBusy(() -> assertNull("the schema record expires on its own clock", service.getSchemaIfPresent(key)));
            // Well past the schema interval, so a clock mistakenly applied to the statistics store would have
            // taken the measurement with it rather than merely racing this read.
            safeSleep(200);

            Map<String, Object> stats = service.getStatistics(StatisticsKey.of(key, "own"));
            assertNotNull("a measurement has no clock and outlives the record beside it", stats);
            assertEquals(5L, stats.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    public void testAStatisticsRecordAccumulatesAcrossHarvestsOfOneRead() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/two-cols.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(path, mtime, TestDatasetIdentities.identity(".csv", "id", Map.of()), false);
            List<DatasetField> schema = List.of(datasetColumn("a", DataType.LONG, true), datasetColumn("b", DataType.LONG, true));
            service.getOrComputeSchema(
                key,
                k -> SchemaCacheEntry.from(
                    schema,
                    "csv",
                    path,
                    Map.of(
                        ExternalStats.CONFIG_FINGERPRINT_KEY,
                        "fp",
                        ExternalStats.MTIME_MILLIS_KEY,
                        mtime,
                        ExternalStats.READ_CONFIG_FINGERPRINT_KEY,
                        "own"
                    ),
                    Map.of()
                )
            );

            // Query 1 of read "bound" projects a: its extremum is filed under "bound".
            Map<String, Object> q1 = new LinkedHashMap<>();
            q1.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            q1.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
            q1.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "bound");
            q1.put(SourceStatisticsSerializer.STATS_COL_PREFIX + "a.min", 1L);
            service.reconcileSourceStats(Map.of(path, q1));

            // Query 2 of the SAME read projects b only.
            Map<String, Object> q2 = new LinkedHashMap<>();
            q2.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            q2.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
            q2.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "bound");
            q2.put(SourceStatisticsSerializer.STATS_COL_PREFIX + "b.min", 2L);
            service.reconcileSourceStats(Map.of(path, q2));

            Map<String, Object> stats = service.getStatistics(StatisticsKey.of(key, "bound"));
            assertNotNull(stats);
            assertEquals(
                "query 1's column must survive query 2's harvest, or alternating projections re-read every time",
                1L,
                stats.get(SourceStatisticsSerializer.STATS_COL_PREFIX + "a.min")
            );
            assertEquals(
                "and query 2's own measurement must be there",
                2L,
                stats.get(SourceStatisticsSerializer.STATS_COL_PREFIX + "b.min")
            );
        }
    }

    /**
     * A statistics record holds no types of its own at all, so a harvest from a DIFFERENT read must not enrich
     * it: there is no resolution it could be normalised against. Contribution matching compares path, mtime and
     * format config and never the read, so every statistics record for a path is matched by every contribution for it.
     * Without the read check, the second one lands on the first one's address and is coerced through the schema
     * record's types, which belong to neither.
     */
    public void testAForeignReadDoesNotEnrichAStatisticsRecord() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "s3://bucket/data/a.csv";
            long mtime = 1000L;
            SchemaCacheKey key = SchemaCacheKey.build(path, mtime, TestDatasetIdentities.identity(".csv", "id", Map.of()), false);
            List<DatasetField> schema = List.of(datasetColumn("a", DataType.LONG, true));
            service.getOrComputeSchema(
                key,
                k -> SchemaCacheEntry.from(
                    schema,
                    "csv",
                    path,
                    Map.of(
                        ExternalStats.CONFIG_FINGERPRINT_KEY,
                        "fp",
                        ExternalStats.MTIME_MILLIS_KEY,
                        mtime,
                        ExternalStats.READ_CONFIG_FINGERPRINT_KEY,
                        "read-own"
                    ),
                    Map.of()
                )
            );

            Map<String, Object> first = new LinkedHashMap<>();
            first.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            first.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
            first.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "read-a");
            first.put(SourceStatisticsSerializer.STATS_COL_PREFIX + "a.max", 11L);
            service.reconcileSourceStats(Map.of(path, first));

            Map<String, Object> second = new LinkedHashMap<>(first);
            second.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "read-b");
            second.put(SourceStatisticsSerializer.STATS_COL_PREFIX + "a.max", 22L);
            service.reconcileSourceStats(Map.of(path, second));

            Map<String, Object> underA = service.getStatistics(StatisticsKey.of(key, "read-a"));
            Map<String, Object> underB = service.getStatistics(StatisticsKey.of(key, "read-b"));
            assertNotNull(underA);
            assertNotNull(underB);
            assertEquals(
                "read-a's record must still hold read-a's measurement",
                11L,
                underA.get(SourceStatisticsSerializer.STATS_COL_PREFIX + "a.max")
            );
            assertEquals("and read-b's its own", 22L, underB.get(SourceStatisticsSerializer.STATS_COL_PREFIX + "a.max"));
        }
    }

    /**
     * {@link #seedSchemaCache} plus a resolved read-configuration fingerprint on the entry's metadata. A safe-miss test
     * needs the stamp: an entry seeded without one refuses every stamped contribution before any merge gate is reached,
     * so a "nothing was committed" assertion over it would pass whatever the gate under test does.
     */
    private static void seedSchemaCacheWithReadConfig(
        ExternalSourceCacheService service,
        SchemaCacheKey key,
        String path,
        String fingerprint,
        String readConfig
    ) throws Exception {
        List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false));
        service.getOrComputeSchema(
            key,
            k -> SchemaCacheEntry.from(
                schema,
                "csv",
                path,
                Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, fingerprint, ExternalStats.READ_CONFIG_FINGERPRINT_KEY, readConfig),
                Map.of()
            )
        );
    }

    private static void seedSchemaCache(ExternalSourceCacheService service, SchemaCacheKey key, String path, String fingerprint)
        throws Exception {
        List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false));
        service.getOrComputeSchema(
            key,
            k -> SchemaCacheEntry.from(schema, "csv", path, Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, fingerprint), Map.of())
        );
    }

    /** Seeds the schema cache with a single column of a chosen resolved {@link DataType}. */
    private static void seedSchemaCacheTyped(
        ExternalSourceCacheService service,
        SchemaCacheKey key,
        String path,
        String fingerprint,
        String columnName,
        DataType columnType
    ) throws Exception {
        List<DatasetField> schema = List.of(datasetColumn(columnName, columnType, true));
        service.getOrComputeSchema(
            key,
            k -> SchemaCacheEntry.from(schema, "ndjson", path, Map.of(ExternalStats.CONFIG_FINGERPRINT_KEY, fingerprint), Map.of())
        );
    }

    /**
     * A stripe delta from a FOREIGN read must not be committed at all, because there is no record whose types
     * are the right ones to normalise it against.
     * <p>
     * The per-stripe coercion targets the schema record's resolved types, and that is sound only when the
     * delta's read IS that record's read — which is what the read-shape gate establishes. Without the gate the
     * delta lands at the foreign read's own address and its extrema are coerced through a resolution that
     * belongs to neither: this read did not produce those types, and the record that did is not this one.
     * <p>
     * It is asserted at the FOREIGN address, which is the part the sibling cases cannot see: they read through
     * the record's own stamp, so a delta misfiled under another read is invisible to them. That is why
     * mutating this gate to a no-op left every test in the suite green.
     * <p>
     * Inject the defect by making the {@code Objects.equals(readConfigStampOf(schemaRecord), delta.readConfig())}
     * gate in {@code applyStripeDelta} a no-op: stripe state appears at the foreign address, carrying a value
     * rounded through a DOUBLE resolution this read never asked for.
     */
    public void testAForeignReadsStripeDeltaIsNotCommittedAnywhere() throws Exception {
        long mtime = 1000L;
        long pastExactDoubleRange = 9007199254740993L; // 2^53 + 1
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/foreign-stripe.csv";
            // The schema record resolves v as DOUBLE under read "own".
            SchemaCacheKey key = seedDoubleTypedRecord(service, path, mtime, "own");

            // A delta from a different read. Its own measurement is exact; DOUBLE cannot hold it.
            Map<String, Object> delta = stripeFragment(mtime, "fp", 30L, 100L, 0, 0, 100, true, true, false);
            delta.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "foreign");
            delta.put(SourceStatisticsSerializer.STATS_COL_PREFIX + "v.min", pastExactDoubleRange);
            service.reconcileSourceStatsFromContributions(Map.of(path, List.of(delta)));

            assertNull(
                "a foreign read's stripe delta must not be committed at its own address: nothing there types it",
                service.getStatistics(StatisticsKey.of(key, "foreign"))
            );
            Map<String, Object> own = service.getStatistics(StatisticsKey.of(key, "own"));
            assertTrue(
                "nor at the record's own address, which did not measure it",
                own == null || own.get(ExternalStats.STRIPE_ENTRY_PREFIX + "0") == null
            );
            assertNull(
                "and the schema record is untouched either way",
                service.getSchemaIfPresent(key).safeMetadata().get(ExternalStats.STRIPE_ENTRY_PREFIX + "0")
            );
        }
    }

    // ===== The separation itself: assertions no composition can satisfy =====

    /**
     * The reconcile never writes the schema store. Asserted by identity, not by content.
     * <p>
     * This is the invariant the whole separation rests on, and it is the one the {@link #warm} helper cannot
     * check: that helper reassembles what the single store used to hold, so a test asserting on the
     * composition would pass whether or not the two kinds of fact are actually apart. Here the seeded instance
     * is captured before the reconcile and compared by reference afterwards — a schema record that was rebuilt
     * with measurements merged in would be a different object even if every served value matched.
     * <p>
     * Inject the defect by having the reconcile put an enriched entry back into the schema store: the
     * {@code assertSame} fails while every value assertion elsewhere in this suite still passes.
     */
    public void testTheReconcileNeverWritesTheSchemaStore() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/untouched.csv";
            long mtime = 1000L;
            SchemaCacheKey key = seedDoubleTypedRecord(service, path, mtime, "own");
            SchemaCacheEntry before = service.getSchemaIfPresent(key);
            assertNotNull(before);

            Map<String, Object> harvest = new LinkedHashMap<>();
            harvest.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            harvest.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
            harvest.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "own");
            harvest.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 4321L);
            harvest.put(SourceStatisticsSerializer.STATS_COL_PREFIX + "v.min", 7.5);
            service.reconcileSourceStats(Map.of(path, harvest));

            assertSame("the reconcile must leave the schema record's instance alone", before, service.getSchemaIfPresent(key));
            assertNull(
                "and it must carry no measurement, whatever the serve composes",
                service.getSchemaIfPresent(key).safeMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
            // The measurement went somewhere: without this the assertions above would also hold if the harvest
            // were dropped entirely, which is the failure mode an earlier cut of this change actually had.
            Map<String, Object> measured = service.getStatistics(StatisticsKey.of(key, "own"));
            assertNotNull("the harvest must be in the statistics store", measured);
            assertEquals(4321L, ((Number) measured.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
        }
    }

    /**
     * Each fact is in exactly one store. A schema record holds the file's shape and no measurements; a
     * statistics record holds measurements and nothing about the shape.
     * <p>
     * Partitioned explicitly rather than asserting a served total, because the duplication this change removes
     * was invisible in the served answer: the old statistics record carried a COPY of the schema record's
     * columns, and every served value was correct while the two kinds of fact were tangled.
     */
    public void testNeitherStoreHoldsTheOtherKindOfFact() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            String path = "file:///data/partitioned.csv";
            long mtime = 1000L;
            SchemaCacheKey key = seedDoubleTypedRecord(service, path, mtime, "own");

            Map<String, Object> harvest = new LinkedHashMap<>();
            harvest.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
            harvest.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
            harvest.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "own");
            harvest.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 11L);
            harvest.put(SourceStatisticsSerializer.STATS_COL_PREFIX + "v.max", 99.0);
            service.reconcileSourceStats(Map.of(path, harvest));

            SchemaCacheEntry schemaRecord = service.getSchemaIfPresent(key);
            assertNotNull(schemaRecord);
            assertEquals(
                "the schema record keeps the file's shape",
                List.of("v"),
                schemaRecord.schema().stream().map(DatasetField::name).toList()
            );
            for (String measurement : schemaRecord.safeMetadata().keySet()) {
                assertFalse(
                    "a schema record must hold no measurement, found [" + measurement + "]",
                    measurement.startsWith(SourceStatisticsSerializer.STATS_COL_PREFIX)
                        || measurement.equals(SourceStatisticsSerializer.STATS_ROW_COUNT)
                        || measurement.startsWith(ExternalStats.STRIPE_ENTRY_PREFIX)
                );
            }

            Map<String, Object> measured = service.getStatistics(StatisticsKey.of(key, "own"));
            assertNotNull(measured);
            assertEquals(99.0, ((Number) measured.get(SourceStatisticsSerializer.STATS_COL_PREFIX + "v.max")).doubleValue(), 0.0);
            // The other direction needs no loop: StatisticsRecord exposes no column accessor at all, so a
            // consumer cannot ask one for a type. There is no assertion to write for a method that does not
            // exist, and a loop over the map for keys nothing can write would pass whatever the code did.
        }
    }

    /**
     * Separate budgets: schema records survive the weight of the measurements taken against them.
     * <p>
     * This is the warmth property the separation buys. Both kinds of fact used to share one slice, and a
     * measurement is heavier per file — for a wide file the harvested {@code _stats.*} map outweighs the schema
     * it was measured against, several stat keys per column against one column name. So a dataset's own
     * measurements evicted the dataset's own schema records, and every evicted file re-inferred on the next
     * query. Now the measurements land in their own slice and cannot reach the schema one.
     * <p>
     * Each file is harvested once under its OWN read, which is where the duplication actually was: a foreign
     * read's harvest was already filed separately, so piling foreign reads on would not exercise this. The
     * fixture is sized so the bare schema records fit their slice with room to spare while the measurements
     * overrun the statistics slice - both asserted as preconditions, so a mis-sized fixture fails loudly
     * instead of passing vacuously. The pressure is asserted on the statistics store's own evictions rather
     * than by comparing its weight against the schema budget: the statistics slice is the smaller of the two,
     * so that comparison could never hold and would make the precondition unsatisfiable rather than strict.
     * <p>
     * Inject the defect by having the reconcile also write the admitted measurements onto the schema record:
     * the schema slice is overrun and the seeded records are evicted.
     */
    public void testSchemaRecordsSurviveTheWeightOfTheirOwnMeasurements() throws Exception {
        Settings settings = Settings.builder().put("esql.external.cache.size", "1mb").put("esql.external.cache.enabled", true).build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings)) {
            int files = 40;
            int columns = 60;
            List<SchemaCacheKey> seeded = new ArrayList<>();
            for (int i = 0; i < files; i++) {
                seeded.add(seedDoubleTypedRecord(service, "file:///data/keep" + i + ".csv", 1000L, "own"));
            }
            Map<String, Object> afterSeeding = service.usageStats();
            long schemaBudget = ((Number) afterSeeding.get("schema_budget_bytes")).longValue();
            long bareWeight = ((Number) afterSeeding.get("schema_cache.weight_bytes")).longValue();
            assertEquals("precondition: every schema record is resident", files, (int) afterSeeding.get("schema_cache.count"));
            assertThat("precondition: the bare records fit with room to spare", bareWeight * 2, lessThan(schemaBudget));

            // Each file measured once, under the read its schema record was resolved with.
            for (int i = 0; i < files; i++) {
                Map<String, Object> harvest = new LinkedHashMap<>();
                harvest.put(ExternalStats.MTIME_MILLIS_KEY, 1000L);
                harvest.put(ExternalStats.CONFIG_FINGERPRINT_KEY, "fp");
                harvest.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, "own");
                harvest.put(SourceStatisticsSerializer.STATS_ROW_COUNT, (long) i);
                for (int c = 0; c < columns; c++) {
                    harvest.put(SourceStatisticsSerializer.STATS_COL_PREFIX + "c" + c + ".min", i * 1000L + c);
                }
                service.reconcileSourceStats(Map.of("file:///data/keep" + i + ".csv", harvest));
            }

            Map<String, Object> stats = service.usageStats();
            long statisticsEvictions = ((Number) stats.get("statistics_cache.evictions")).longValue();
            assertThat(
                "precondition: the measurements must overrun their OWN slice, or this proves nothing - a fixture that "
                    + "fits leaves the stores untested rather than isolated",
                statisticsEvictions,
                greaterThan(0L)
            );
            assertEquals(
                "the schema records must all survive the weight of their own measurements",
                files,
                (int) stats.get("schema_cache.count")
            );
            for (SchemaCacheKey key : seeded) {
                assertNotNull("evicted: " + key.location(), service.getSchemaIfPresent(key));
            }
        }
    }

    /**
     * The entry a warm serve would compose for {@code key}: the schema record's own file facts, with the
     * measurements committed under that record's read layered over them.
     * <p>
     * It exists because the two kinds of fact are now two stores. These cases predate the split and assert on
     * one map, which is still the right thing for them to assert: what a query is served is the composition,
     * and composing here the way {@code ExternalSourceResolver#buildMetadataFromCache} does keeps them testing
     * the served answer rather than the storage layout. A case that means to pin WHICH store a fact is in reads
     * the stores directly instead.
     */
    private static SchemaCacheEntry warm(ExternalSourceCacheService service, SchemaCacheKey key) {
        SchemaCacheEntry schema = service.getSchemaIfPresent(key);
        assertNotNull("no schema record at " + key, schema);
        String stamp = schema.safeMetadata().get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY) instanceof String str && str.isEmpty() == false
            ? str
            : null;
        Map<String, Object> statistics = service.getStatistics(StatisticsKey.of(key, stamp));
        if (statistics == null || statistics.isEmpty()) {
            return schema;
        }
        Map<String, Object> composed = new HashMap<>(schema.safeMetadata());
        composed.putAll(statistics);
        return schema.withSafeMetadata(composed);
    }

    private static Map<String, Object> wholeFileStats(long mtime, String fingerprint, long rows) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(ExternalStats.MTIME_MILLIS_KEY, mtime);
        m.put(ExternalStats.CONFIG_FINGERPRINT_KEY, fingerprint);
        m.put(SourceStatisticsSerializer.STATS_ROW_COUNT, rows);
        return m;
    }

    /** A coverage-addressed partial chunk: {@code rows} rows observed over byte range [{@code start},{@code end}). */
    private static Map<String, Object> coveredChunk(long mtime, String fingerprint, long rows, long start, long end, boolean last) {
        Map<String, Object> m = wholeFileStats(mtime, fingerprint, rows);
        m.put(ExternalStats.PARTIAL_CHUNK_KEY, Boolean.TRUE);
        m.put(ExternalStats.COVERAGE_START_KEY, start);
        m.put(ExternalStats.COVERAGE_END_KEY, end);
        m.put(ExternalStats.COVERAGE_IS_LAST_KEY, last);
        return m;
    }

    /**
     * An orthogonal-model stripe fragment as a reader emits it: {@code rows} records of stripe
     * {@code ordinal}, covering the record-canonical byte sub-range [{@code start},{@code end}), with
     * the tiling anchors {@code atStart} (holds the stripe's first record), {@code atEnd} (reached the
     * next stripe / EOF), and {@code eof} (observed end-of-input). See {@code ExternalStats}.
     */
    private static Map<String, Object> stripeFragment(
        long mtime,
        String fingerprint,
        long rows,
        long stripeSize,
        long ordinal,
        long start,
        long end,
        boolean atStart,
        boolean atEnd,
        boolean eof
    ) {
        Map<String, Object> m = wholeFileStats(mtime, fingerprint, rows);
        m.put(ExternalStats.PARTIAL_CHUNK_KEY, Boolean.TRUE);
        m.put(ExternalStats.STRIPE_SIZE_KEY, stripeSize);
        m.put(ExternalStats.STRIPE_ORDINAL_KEY, ordinal);
        m.put(ExternalStats.COVERAGE_START_KEY, start);
        m.put(ExternalStats.COVERAGE_END_KEY, end);
        m.put(ExternalStats.STRIPE_AT_START_KEY, atStart);
        m.put(ExternalStats.STRIPE_AT_END_KEY, atEnd);
        m.put(ExternalStats.COVERAGE_IS_LAST_KEY, eof);
        return m;
    }

    private static SchemaCacheEntry testSchemaEntry() {
        List<DatasetField> schema = List.of(
            datasetColumn("id", DataType.LONG, false),
            datasetColumn("name", DataType.KEYWORD, true),
            datasetColumn("value", DataType.DOUBLE, true)
        );
        return SchemaCacheEntry.from(schema, "parquet", "s3://bucket/data/file.parquet", Map.of(), Map.of());
    }

    private static FileList testGenericFileList() {
        Instant now = Instant.now();
        List<StorageEntry> entries = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            entries.add(
                new StorageEntry(StoragePath.of("s3://bucket/data/part-" + Strings.format("%05d", i) + ".parquet"), 1024L * (i + 1), now)
            );
        }
        return GlobExpander.fileListOf(entries, "s3://bucket/data/*.parquet");
    }

    private static FileList testCompactFileList() {
        return GlobExpander.compact(testGenericFileList(), "s3://bucket/data/");
    }

    private static FileList testCompactHiveFileList() {
        return GlobExpander.compact(testHiveGenericFileList(), "s3://bucket/data/");
    }

    private static FileList testHiveGenericFileList() {
        Instant now = Instant.now();
        List<StorageEntry> entries = new ArrayList<>();

        String[] years = { "2024", "2025" };
        String[] months = { "01", "06", "12" };
        int fileIdx = 0;
        for (String year : years) {
            for (String month : months) {
                for (int f = 0; f < 2; f++) {
                    StoragePath path = StoragePath.of(
                        "s3://bucket/data/year=" + year + "/month=" + month + "/part-" + Strings.format("%05d", fileIdx) + ".parquet"
                    );
                    entries.add(new StorageEntry(path, 1024L * (fileIdx + 1), now));
                    fileIdx++;
                }
            }
        }

        // Detect partitions the way production does, so the fixture exercises the real typing and
        // percent-decoding rather than the on-disk spelling a hand-built PartitionMetadata would carry.
        PartitionMetadata pm = HivePartitionDetector.INSTANCE.detect(entries, WarningSinks.FAILING);
        return GlobExpander.fileListOf(entries, "s3://bucket/data/*" + "*/*.parquet", pm);
    }

    public void testOccupancyAccessorsEnabledDisabledAndZeroBudget() throws Exception {
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(defaultSettings())) {
            assertTrue(service.listingBudgetBytes() > 0L);
            assertTrue(service.schemaBudget() > 0L);
            assertEquals(0L, service.listingWeightBytes());
            assertEquals(0L, service.schemaWeightBytes());

            ListingCacheKey listingKey = ListingCacheKey.build("s3", "bucket", "/data/*.parquet", "", "", Map.of(), "");
            service.getOrComputeListing(listingKey, k -> testCompactFileList());
            SchemaCacheKey schemaKey = SchemaCacheKey.build(
                "s3://bucket/data/file.parquet",
                1000L,
                TestDatasetIdentities.identity(".parquet", "", Map.of()),
                false
            );
            service.putSchema(schemaKey, testSchemaEntry());

            assertTrue(service.listingWeightBytes() > 0L);
            assertTrue(service.schemaWeightBytes() > 0L);

            service.setEnabled(false);
            assertEquals(0L, service.listingWeightBytes());
            assertEquals(0L, service.listingBudgetBytes());
            assertEquals(0L, service.schemaWeightBytes());
            assertEquals(0L, service.schemaBudget());
        }

        Settings zeroBudget = Settings.builder().put("esql.external.cache.size", "0b").put("esql.external.cache.enabled", true).build();
        try (ExternalSourceCacheService zero = new ExternalSourceCacheService(zeroBudget)) {
            assertEquals(0L, zero.listingBudgetBytes());
            assertEquals(0L, zero.listingWeightBytes());
            assertEquals(0L, zero.schemaBudget());
            assertEquals(0L, zero.schemaWeightBytes());
        }
    }

    public void testGetListingIfMatchingReturnsNullWhenPromotedEntryExpiresDuringPredicate() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings settings = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.listing.ttl", "10s")
            .build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings, clockNanos::get)) {
            String pattern = "s3://bucket/expiring/*.parquet";
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/expiring/*.parquet", "ep1", "", Map.of(), "unbounded");
            List<StorageEntry> p1 = List.of(new StorageEntry(StoragePath.of("s3://bucket/expiring/p=1/a.parquet"), 10, Instant.EPOCH));
            List<StorageEntry> p2 = List.of(new StorageEntry(StoragePath.of("s3://bucket/expiring/p=2/b.parquet"), 10, Instant.EPOCH));

            long gen = service.captureListingGeneration(key);
            long chain = service.publishPrefixListingIfLonger(key, p1, "t1", 1, gen);
            assertTrue(chain > 0);

            clockNanos.set(TimeUnit.SECONDS.toNanos(7));
            assertTrue(
                service.promotePrefixToCompleteListing(
                    key,
                    "t1",
                    p2,
                    chain,
                    2L,
                    100,
                    1000,
                    entries -> GlobExpander.compactedListingOf(entries, pattern, HIVE_ON)
                )
            );
            long hitsBefore = (Long) service.usageStats().get("listing_cache.hits");
            AtomicBoolean predicateRan = new AtomicBoolean();
            FileList result = service.getListingIfMatching(key, fileList -> {
                predicateRan.set(true);
                clockNanos.set(TimeUnit.SECONDS.toNanos(10));
                return true;
            });
            assertTrue(predicateRan.get());
            assertNull("entry whose inherited deadline elapsed during predicate must miss", result);
            assertEquals(
                "expired entry must not record a cache hit or touch LRU",
                hitsBefore,
                service.usageStats().get("listing_cache.hits")
            );
            assertNull(service.getListingIfPresent(key));
        }
    }

    public void testGetListingIfMatchingReturnsNullWhenPromotedEntryExpiresDuringCacheGet() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        AtomicBoolean predicateRan = new AtomicBoolean();
        AtomicLong postPredicateReads = new AtomicLong();
        Settings settings = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.listing.ttl", "10s")
            .build();
        try (ExternalSourceCacheService service = new ExternalSourceCacheService(settings, () -> {
            if (predicateRan.get() && postPredicateReads.incrementAndGet() >= 2L) {
                return TimeUnit.SECONDS.toNanos(10);
            }
            return clockNanos.get();
        })) {
            String pattern = "s3://bucket/expiring-get/*.parquet";
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/expiring-get/*.parquet", "ep1", "", Map.of(), "unbounded");
            List<StorageEntry> p1 = List.of(new StorageEntry(StoragePath.of("s3://bucket/expiring-get/p=1/a.parquet"), 10, Instant.EPOCH));
            List<StorageEntry> p2 = List.of(new StorageEntry(StoragePath.of("s3://bucket/expiring-get/p=2/b.parquet"), 10, Instant.EPOCH));

            long gen = service.captureListingGeneration(key);
            long chain = service.publishPrefixListingIfLonger(key, p1, "t1", 1, gen);
            assertTrue(chain > 0);

            clockNanos.set(TimeUnit.SECONDS.toNanos(7));
            assertTrue(
                service.promotePrefixToCompleteListing(
                    key,
                    "t1",
                    p2,
                    chain,
                    2L,
                    100,
                    1000,
                    entries -> GlobExpander.compactedListingOf(entries, pattern, HIVE_ON)
                )
            );
            FileList result = service.getListingIfMatching(key, fileList -> {
                predicateRan.set(true);
                return true;
            });
            assertTrue(predicateRan.get());
            assertNull("entry whose inherited deadline elapsed during listingStore.get must miss", result);
        }
    }

    // === Wave-3 PR4: SSD listing spill ===

    private static DiskSlabByteCache newTestDiskCache(Path dir, AtomicLong clockNanos) throws IOException {
        return newTestDiskCache(dir, clockNanos, 32L * 1024L * 1024L);
    }

    private static DiskSlabByteCache newTestDiskCache(Path dir, AtomicLong clockNanos, long maxPendingStreamingHeapBytes)
        throws IOException {
        DiskSlabByteCache.Layout layout = new DiskSlabByteCache.Layout(1024L * 1024L, 2, 1024L * 1024L, 2, 1024, 512);
        return new DiskSlabByteCache(
            dir,
            layout,
            512L * 1024L,
            4L * 1024L * 1024L,
            64,
            DiskSlabByteCache.DataAdmission.ALWAYS,
            16,
            maxPendingStreamingHeapBytes,
            TimeUnit.SECONDS.toNanos(1),
            clockNanos::get,
            Files::deleteIfExists,
            path -> FileChannel.open(
                path,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
            )
        );
    }

    private static FileList makeCompactListing(String prefix, int fileCount) {
        String pattern = "s3://bucket/" + prefix + "/*.parquet";
        List<StorageEntry> entries = new ArrayList<>(fileCount);
        for (int i = 0; i < fileCount; i++) {
            entries.add(
                new StorageEntry(
                    StoragePath.of("s3://bucket/" + prefix + "/p=" + (i % 4) + "/part-" + i + ".parquet"),
                    100L + i,
                    Instant.ofEpochMilli(1_700_000_000L + i),
                    String.format(java.util.Locale.ROOT, "%032x", i)
                )
            );
        }
        return GlobExpander.compactedListingOf(entries, pattern, HIVE_ON);
    }

    public void testSsdSpillOversizeBypassesHeapAndHitsSyncAndAsync() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings tinyHeap = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "64kb")
            .put("esql.external.cache.listing.ttl", "60s")
            .build();
        try (
            DiskSlabByteCache disk = newTestDiskCache(createTempDir(), clockNanos);
            ExternalSourceCacheService service = new ExternalSourceCacheService(tinyHeap, clockNanos::get, true)
        ) {
            service.attachDiskByteCache(disk, () -> 10_000);
            FileList large = makeCompactListing("oversize", 400);
            assertTrue(large.estimatedBytes() > service.listingMaxEntryBytes());
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/oversize/*.parquet", "ep1", "", Map.of(), "unbounded");

            AtomicInteger originCalls = new AtomicInteger();
            FileList cold = service.getOrComputeListing(key, k -> {
                originCalls.incrementAndGet();
                return large;
            });
            assertEquals(1, originCalls.get());
            assertEquals(400, cold.fileCount());
            assertNull("oversize listing must bypass heap", service.getListingIfPresent(key));
            disk.awaitPendingWritesForTests(5_000);
            assertEquals(1, disk.indexSize());

            // Sync hit from SSD without invoking origin loader
            FileList syncHit = service.getOrComputeListing(key, k -> {
                originCalls.incrementAndGet();
                return large;
            });
            assertEquals(1, originCalls.get());
            assertEquals(400, syncHit.fileCount());
            assertNull("oversize SSD hit must not be stuffed into heap", service.getListingIfPresent(key));

            // Concurrent async callers coalesce onto one leader SSD decode (zero origin calls)
            CountDownLatch leaderInDecode = new CountDownLatch(1);
            CountDownLatch followerSubscribed = new CountDownLatch(1);
            PlainActionFuture<FileList> f1 = new PlainActionFuture<>();
            PlainActionFuture<FileList> f2 = new PlainActionFuture<>();
            long hitsBefore = disk.hits();
            service.setBeforeSsdDecodeHandoffForTests(() -> {
                leaderInDecode.countDown();
                try {
                    assertTrue(followerSubscribed.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("interrupted waiting for follower", e);
                }
            });
            service.setOnListingWaiterSubscribedForTests(subscribedKey -> {
                if (subscribedKey.equals(key)) {
                    followerSubscribed.countDown();
                }
            });
            try {
                service.getOrComputeListingAsync(key, l -> {
                    originCalls.incrementAndGet();
                    l.onResponse(large);
                }, f1);
                assertTrue(leaderInDecode.await(5, TimeUnit.SECONDS));
                service.getOrComputeListingAsync(key, l -> {
                    originCalls.incrementAndGet();
                    l.onResponse(large);
                }, f2);
                assertEquals(400, f1.get(5, TimeUnit.SECONDS).fileCount());
                assertEquals(400, f2.get(5, TimeUnit.SECONDS).fileCount());
            } finally {
                service.setBeforeSsdDecodeHandoffForTests(null);
                service.setOnListingWaiterSubscribedForTests(null);
            }
            assertEquals(1, originCalls.get());
            assertEquals(hitsBefore + 1L, disk.hits());

            // Cache-only lookup must stay heap-only (zero SSD reads)
            long hitsAfter = disk.hits();
            assertNull(service.getListingIfPresent(key));
            assertNull(service.getListingIfMatching(key, fl -> true));
            assertEquals(hitsAfter, disk.hits());
        }
    }

    public void testSsdSpillOnHeapEvictionAndZeroIoOnHeapHit() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings smallHeap = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "64kb")
            .put("esql.external.cache.listing.ttl", "60s")
            .build();
        try (
            DiskSlabByteCache disk = newTestDiskCache(createTempDir(), clockNanos);
            ExternalSourceCacheService service = new ExternalSourceCacheService(smallHeap, clockNanos::get, true)
        ) {
            service.attachDiskByteCache(disk, () -> 10_000);
            List<ListingCacheKey> keys = new ArrayList<>();
            int perListing = 80;
            FileList sample = makeCompactListing("evict-0", perListing);
            assertTrue(sample.estimatedBytes() <= service.listingMaxEntryBytes());

            // Insert enough entries to force capacity eviction from heap to SSD
            int count = 6;
            for (int i = 0; i < count; i++) {
                ListingCacheKey k = ListingCacheKey.build("s3", "bucket", "/evict-" + i + "/*.parquet", "ep1", "", Map.of(), "unbounded");
                keys.add(k);
                FileList fl = makeCompactListing("evict-" + i, perListing);
                service.getOrComputeListing(k, x -> fl);
            }
            disk.awaitPendingWritesForTests(5_000);
            assertTrue("expected at least one evicted entry spilled to SSD", disk.indexSize() >= 1);

            // Heap-hot last key performs zero SSD I/O
            ListingCacheKey hotKey = keys.get(count - 1);
            assertNotNull(service.getListingIfPresent(hotKey));
            long hitsBefore = disk.hits();
            long missesBefore = disk.misses();
            FileList hot = service.getOrComputeListing(hotKey, x -> { throw new AssertionError("should hit heap"); });
            assertEquals(perListing, hot.fileCount());
            assertEquals(hitsBefore, disk.hits());
            assertEquals(missesBefore, disk.misses());

            // Evicted key served from SSD without invoking origin loader
            ListingCacheKey evictedKey = null;
            for (ListingCacheKey k : keys) {
                if (service.getListingIfPresent(k) == null) {
                    evictedKey = k;
                    break;
                }
            }
            assertNotNull(evictedKey);
            AtomicInteger loaderCalls = new AtomicInteger();
            FileList restored = service.getOrComputeListing(evictedKey, x -> {
                loaderCalls.incrementAndGet();
                return makeCompactListing("fallback", perListing);
            });
            assertEquals(0, loaderCalls.get());
            assertEquals(perListing, restored.fileCount());
        }
    }

    public void testPrefixWritesZeroSpillAndEofPromotionCarriesOriginalDeadline() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings tinyHeap = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "64kb")
            .put("esql.external.cache.listing.ttl", "10s")
            .build();
        try (
            DiskSlabByteCache disk = newTestDiskCache(createTempDir(), clockNanos);
            ExternalSourceCacheService service = new ExternalSourceCacheService(tinyHeap, clockNanos::get, true)
        ) {
            service.attachDiskByteCache(disk, () -> 10_000);
            String pattern = "s3://bucket/promo/*.parquet";
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/promo/*.parquet", "ep1", "", Map.of(), "unbounded");
            List<StorageEntry> p1 = new ArrayList<>();
            List<StorageEntry> p2 = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                p1.add(new StorageEntry(StoragePath.of("s3://bucket/promo/p=1/a-" + i + ".parquet"), 10, Instant.EPOCH));
            }
            for (int i = 0; i < 390; i++) {
                p2.add(new StorageEntry(StoragePath.of("s3://bucket/promo/p=2/b-" + i + ".parquet"), 10, Instant.EPOCH));
            }
            long gen = service.captureListingGeneration(key);
            long chain = service.publishPrefixListingIfLonger(key, p1, "t1", 10, gen);
            assertTrue(chain > 0);
            disk.awaitPendingWritesForTests(5_000);
            assertEquals("prefix write must never spill to SSD", 0L, disk.writes());

            // Advance clock 5s, promote oversize prefix -> deadline remains t=10s (not t=15s!)
            clockNanos.set(TimeUnit.SECONDS.toNanos(5));
            boolean promoted = service.promotePrefixToCompleteListing(
                key,
                "t1",
                p2,
                chain,
                400L,
                10_000,
                10_000,
                entries -> GlobExpander.compactedListingOf(entries, pattern, HIVE_ON)
            );
            assertTrue(promoted);
            assertNull("promoted oversize entry must retire exact prefix from heap", service.getPrefixListingIfPresent(key));
            disk.awaitPendingWritesForTests(5_000);
            assertEquals(1, disk.indexSize());

            // Still valid at t=9s
            clockNanos.set(TimeUnit.SECONDS.toNanos(9));
            AtomicInteger loaderCalls = new AtomicInteger();
            FileList hit = service.getOrComputeListing(key, k -> {
                loaderCalls.incrementAndGet();
                return makeCompactListing("reload", 1);
            });
            assertEquals(0, loaderCalls.get());
            assertEquals(400, hit.fileCount());

            // Expired at t=10s (original deadline, NOT renewed on read or promotion!)
            clockNanos.set(TimeUnit.SECONDS.toNanos(10));
            FileList reloaded = service.getOrComputeListing(key, k -> {
                loaderCalls.incrementAndGet();
                return makeCompactListing("reload", 1);
            });
            assertEquals(1, loaderCalls.get());
            assertEquals(1, reloaded.fileCount());
        }
    }

    public void testSsdDecodeFailureAndBudgetRefusalFallBackOnce() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings tinyHeap = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "64kb")
            .put("esql.external.cache.listing.ttl", "60s")
            .build();
        try (
            DiskSlabByteCache disk = newTestDiskCache(createTempDir(), clockNanos);
            ExternalSourceCacheService service = new ExternalSourceCacheService(tinyHeap, clockNanos::get, true)
        ) {
            service.attachDiskByteCache(disk, () -> 10_000);
            service.setListingDecodeBudgetForTests(new CompactListingCodec.DecodeBudget(16L));
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/budget-miss/*.parquet", "ep1", "", Map.of(), "unbounded");
            FileList large = makeCompactListing("budget-miss", 400);
            AtomicInteger calls = new AtomicInteger();
            service.getOrComputeListing(key, k -> {
                calls.incrementAndGet();
                return large;
            });
            disk.awaitPendingWritesForTests(5_000);
            assertEquals(1, disk.indexSize());

            // Decode budget refuses -> fails open to origin loader once
            FileList fallback = service.getOrComputeListing(key, k -> {
                calls.incrementAndGet();
                return large;
            });
            assertEquals(2, calls.get());
            assertEquals(400, fallback.fileCount());
        }
    }

    public void testSsdInvalidationFencesHandoffAndScopesNamespace() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings tinyHeap = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "64kb")
            .put("esql.external.cache.listing.ttl", "60s")
            .build();
        try (
            DiskSlabByteCache disk = newTestDiskCache(createTempDir(), clockNanos);
            ExternalSourceCacheService service = new ExternalSourceCacheService(tinyHeap, clockNanos::get, true)
        ) {
            service.attachDiskByteCache(disk, () -> 10_000);
            ListingCacheKey k1 = ListingCacheKey.build("s3", "bucket", "/ds/*.parquet", "ep1", "credA", Map.of(), "f1");
            ListingCacheKey k1Alias = ListingCacheKey.build("s3", "bucket", "/ds/*.parquet", "ep1", "credB", Map.of(), "f2");
            ListingCacheKey kOther = ListingCacheKey.build("s3", "bucket", "/ds/*.parquet", "ep2", "credA", Map.of(), "f1");

            FileList fl1 = makeCompactListing("ds-a", 400);
            FileList fl2 = makeCompactListing("ds-b", 400);
            service.getOrComputeListing(k1, k -> fl1);
            service.getOrComputeListing(k1Alias, k -> fl1);
            service.getOrComputeListing(kOther, k -> fl2);
            disk.awaitPendingWritesForTests(5_000);

            // Place a non-listing sentinel key in the same shared ring
            String footerKey = "unrelated-footer-sentinel";
            assertTrue(disk.offerMetadataAsync(footerKey, new byte[] { 1, 2, 3 }, TimeUnit.SECONDS.toNanos(60), null, null));
            disk.awaitPendingWritesForTests(5_000);
            assertEquals(4, disk.indexSize());

            // Dataset-wide invalidation removes k1 + k1Alias, keeps kOther and footer sentinel
            service.invalidateListings(List.of(k1));
            assertNull(disk.tryAcquireMetadataRead(ExternalSourceCacheService.listingDiskKeyForTests(k1)));
            assertNull(disk.tryAcquireMetadataRead(ExternalSourceCacheService.listingDiskKeyForTests(k1Alias)));
            try (
                DiskSlabByteCache.ReadLease otherLease = disk.tryAcquireMetadataRead(
                    ExternalSourceCacheService.listingDiskKeyForTests(kOther)
                )
            ) {
                assertNotNull(otherLease);
            }
            try (DiskSlabByteCache.ReadLease footerLease = disk.tryAcquireMetadataRead(footerKey)) {
                assertNotNull(footerLease);
            }

            // Latched invalidate between SSD decode and handoff must prevent both delivery and re-admission (async rail)
            FileList flFreshAsync = makeCompactListing("ds-b-fresh-async", 405);
            AtomicBoolean latchRan = new AtomicBoolean();
            service.setBeforeSsdDecodeHandoffForTests(() -> {
                if (latchRan.compareAndSet(false, true)) {
                    service.invalidateListings(List.of(kOther));
                }
            });
            PlainActionFuture<FileList> raced = new PlainActionFuture<>();
            service.getOrComputeListingAsync(kOther, l -> l.onResponse(flFreshAsync), raced);
            assertEquals(405, raced.get(5, TimeUnit.SECONDS).fileCount());
            assertTrue(latchRan.get());
            assertNull(service.getListingIfPresent(kOther));
            assertNull(disk.tryAcquireMetadataRead(ExternalSourceCacheService.listingDiskKeyForTests(kOther)));

            // Repopulate SSD for sync rail race check with a distinct origin result
            service.setBeforeSsdDecodeHandoffForTests(null);
            service.getOrComputeListing(kOther, k -> fl2);
            disk.awaitPendingWritesForTests(5_000);
            FileList flFreshSync = makeCompactListing("ds-b-fresh-sync", 407);
            AtomicBoolean syncLatchRan = new AtomicBoolean();
            service.setBeforeSsdDecodeHandoffForTests(() -> {
                if (syncLatchRan.compareAndSet(false, true)) {
                    service.invalidateListings(List.of(kOther));
                }
            });
            FileList syncRaced = service.getOrComputeListing(kOther, k -> flFreshSync);
            service.setBeforeSsdDecodeHandoffForTests(null);
            assertEquals(407, syncRaced.fileCount());
            assertTrue(syncLatchRan.get());
            assertNull(service.getListingIfPresent(kOther));
            assertNull(disk.tryAcquireMetadataRead(ExternalSourceCacheService.listingDiskKeyForTests(kOther)));

            // clearAll drops all listings but preserves unrelated footer sentinel in the shared ring
            service.clearAll();
            try (DiskSlabByteCache.ReadLease footerLease = disk.tryAcquireMetadataRead(footerKey)) {
                assertNotNull("clearAll must be namespace-scoped", footerLease);
            }
        }
    }

    public void testSsdExpiryDuringDecodeAndRealSlabReplacementCrcAndShutdown() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings tinyHeap = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "64kb")
            .put("esql.external.cache.listing.ttl", "10s")
            .build();
        Path dir = createTempDir();
        try (
            DiskSlabByteCache disk = newTestDiskCache(dir, clockNanos);
            ExternalSourceCacheService service = new ExternalSourceCacheService(tinyHeap, clockNanos::get, true)
        ) {
            service.attachDiskByteCache(disk, () -> 10_000);
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/expire-decode/*.parquet", "ep1", "", Map.of(), "unbounded");
            FileList fl1 = makeCompactListing("exp-a", 400);
            FileList fl2 = makeCompactListing("exp-b", 401);
            AtomicInteger calls = new AtomicInteger();
            service.getOrComputeListing(key, k -> {
                calls.incrementAndGet();
                return fl1;
            });
            disk.awaitPendingWritesForTests(5_000);

            // Advance clock past TTL during decode -> must fall back once to origin loader
            service.setBeforeSsdDecodeHandoffForTests(() -> clockNanos.set(TimeUnit.SECONDS.toNanos(10)));
            FileList reloaded = service.getOrComputeListing(key, k -> {
                calls.incrementAndGet();
                return fl2;
            });
            service.setBeforeSsdDecodeHandoffForTests(null);
            assertEquals(2, calls.get());
            assertEquals(401, reloaded.fileCount());
            disk.awaitPendingWritesForTests(5_000);

            // Stale older ticket must NOT overwrite newer slot (replacement fencing)
            Object diskKey = ExternalSourceCacheService.listingDiskKeyForTests(key);
            int len = CompactListingCodec.computeEncodedLength(fl1);
            boolean queued = disk.offerStreamingAsync(
                diskKey,
                len,
                fl1.estimatedBytes(),
                true,
                TimeUnit.SECONDS.toNanos(30),
                1L, // strictly lower than newer ticket assigned above
                null,
                sink -> CompactListingCodec.writeTo(fl1, sink::write)
            );
            assertTrue(queued);
            disk.awaitPendingWritesForTests(5_000);
            FileList stillNew = service.getOrComputeListing(key, k -> { throw new AssertionError("expected newer SSD entry"); });
            assertEquals(401, stillNew.fileCount());

            // Corrupt slab file bytes on disk -> CRC mismatch fails closed, releases lease, falls back once
            Path slabFile = dir.resolve("meta-slab-1.bin");
            if (Files.exists(slabFile) == false) {
                try (var stream = Files.list(dir)) {
                    slabFile = stream.filter(p -> p.getFileName().toString().startsWith("meta-slab-")).findFirst().orElseThrow();
                }
            }
            int fl1Len = CompactListingCodec.computeEncodedLength(fl1);
            byte[] rawSlab = Files.readAllBytes(slabFile);
            rawSlab[fl1Len + 16] = (byte) (rawSlab[fl1Len + 16] ^ 0xFF);
            Files.write(slabFile, rawSlab);
            FileList afterCorrupt = service.getOrComputeListing(key, k -> {
                calls.incrementAndGet();
                return fl1;
            });
            assertEquals(3, calls.get());
            assertEquals(400, afterCorrupt.fileCount());
            assertTrue(disk.corruptOrIoErrors() >= 1L);
            disk.awaitPendingWritesForTests(5_000);
        }

        // Real default-layout smoke test + clean disable/shutdown
        Settings realSettings = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "64kb")
            .put("esql.external.cache.listing.ttl", "60s")
            .build();
        try (
            DiskSlabByteCache realDisk = new DiskSlabByteCache(createTempDir(), 32L * 1024L * 1024L);
            ExternalSourceCacheService service = new ExternalSourceCacheService(realSettings)
        ) {
            service.attachDiskByteCache(realDisk, () -> 10_000);
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/smoke/*.parquet", "ep1", "", Map.of(), "unbounded");
            FileList fl = makeCompactListing("smoke", 400);
            service.getOrComputeListing(key, k -> fl);
            realDisk.awaitPendingWritesForTests(5_000);
            assertEquals(1, realDisk.indexSize());
            service.setEnabled(false);
            assertEquals(0, realDisk.indexSize());
        }
    }

    /**
     * P2-2 (PR4): a queued SSD listing read must abort cleanly on {@link DiskSlabByteCache#close()},
     * releasing its {@link DiskSlabByteCache.ReadLease} and completing the in-flight future rather than stranding.
     */
    public void testQueuedSsdReadAbortedCleanlyOnClose() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings tinyHeap = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "64kb")
            .put("esql.external.cache.listing.ttl", "60s")
            .build();
        int readThreads;
        CountDownLatch releaseBlockers = new CountDownLatch(1);
        try (
            DiskSlabByteCache disk = newTestDiskCache(createTempDir(), clockNanos);
            ExternalSourceCacheService service = new ExternalSourceCacheService(tinyHeap, clockNanos::get, true)
        ) {
            service.attachDiskByteCache(disk, () -> 10_000);
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/close-queued/*.parquet", "ep1", "", Map.of(), "unbounded");
            FileList fl = makeCompactListing("close-queued", 400);
            service.getOrComputeListing(key, k -> fl);
            disk.awaitPendingWritesForTests(5_000);
            assertEquals(1, disk.indexSize());

            readThreads = disk.readThreadsForTests();
            CountDownLatch allBlocked = new CountDownLatch(readThreads);
            for (int i = 0; i < readThreads; i++) {
                disk.submitRead(new DiskSlabByteCache.ReadTask() {
                    @Override
                    public void run() {
                        allBlocked.countDown();
                        try {
                            releaseBlockers.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }

                    @Override
                    public void abort() {}
                });
            }
            assertTrue(allBlocked.await(5, TimeUnit.SECONDS));

            PlainActionFuture<FileList> queuedRead = new PlainActionFuture<>();
            service.getOrComputeListingAsync(key, l -> { throw new AssertionError("must not fall back on close"); }, queuedRead);
            disk.close();

            ExecutionException ex = expectThrows(ExecutionException.class, () -> queuedRead.get(5, TimeUnit.SECONDS));
            assertTrue("expected IOException on close, got: " + ex.getCause(), ex.getCause() instanceof IOException);
        } finally {
            releaseBlockers.countDown();
        }
    }

    public void testAsyncSsdFallbackRestoresOriginContext() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings tinyHeap = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "64kb")
            .put("esql.external.cache.listing.ttl", "60s")
            .build();
        try (
            DiskSlabByteCache disk = newTestDiskCache(createTempDir(), clockNanos);
            ExternalSourceCacheService service = new ExternalSourceCacheService(tinyHeap, clockNanos::get, true)
        ) {
            ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
            service.attachDiskByteCache(disk, () -> 10_000, threadContext);
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/fallback-ctx/*.parquet", "ep1", "", Map.of(), "unbounded");
            FileList large = makeCompactListing("fallback-ctx", 400);
            service.getOrComputeListing(key, k -> large);
            disk.awaitPendingWritesForTests(5_000);
            assertEquals(1, disk.indexSize());

            // Force async SSD decode failure so the worker falls back to the origin compute lambda.
            service.setListingDecodeBudgetForTests(new CompactListingCodec.DecodeBudget(16L));

            ExternalPlanningIo io = new ExternalPlanningIo();
            RowGroupIo lease = new RowGroupIo();
            BooleanSupplier cancelled = () -> false;
            CacheInsertionObserver observer = new CacheInsertionObserver() {
                @Override
                public void onListingInserted() {}

                @Override
                public void onSchemaInserted() {}

                @Override
                public void onFooterBytesInserted() {}

                @Override
                public void onParsedFooterInserted() {}
            };
            AtomicReference<ExternalPlanningIo> seenIo = new AtomicReference<>();
            AtomicReference<RowGroupIo> seenLease = new AtomicReference<>();
            AtomicReference<BooleanSupplier> seenCancelled = new AtomicReference<>();
            AtomicReference<CacheInsertionObserver> seenObserver = new AtomicReference<>();
            AtomicReference<String> seenOriginHeader = new AtomicReference<>();
            AtomicReference<String> seenCompletionHeader = new AtomicReference<>();
            PlainActionFuture<FileList> future = new PlainActionFuture<>();
            ActionListener<FileList> listener = ActionListener.wrap(response -> {
                seenCompletionHeader.set(threadContext.getHeader("x-query-id"));
                future.onResponse(response);
            }, failure -> {
                seenCompletionHeader.set(threadContext.getHeader("x-query-id"));
                future.onFailure(failure);
            });

            try (
                ThreadContext.StoredContext ignoredTc = threadContext.stashContext();
                Releasable ignoredIo = ExternalPlanningIo.activate(io);
                StorageIoAffinity.Scope ignoredScope = StorageIoAffinity.open(lease, false);
                Releasable ignoredObserver = CacheInsertionObserver.activate(observer)
            ) {
                threadContext.putHeader("x-query-id", "q-ssd-fallback");
                StorageRetryCancellation.runWithCancellation(cancelled, () -> service.getOrComputeListingAsync(key, originListener -> {
                    seenOriginHeader.set(threadContext.getHeader("x-query-id"));
                    seenIo.set(ExternalPlanningIo.current());
                    StorageIoAffinity.Scope scope = StorageIoAffinity.current();
                    seenLease.set(scope == null ? null : scope.lease());
                    seenCancelled.set(StorageRetryCancellation.current());
                    seenObserver.set(CacheInsertionObserver.current());
                    originListener.onResponse(large);
                }, listener));
            }

            assertEquals(400, future.get(5, TimeUnit.SECONDS).fileCount());
            assertEquals("q-ssd-fallback", seenOriginHeader.get());
            assertEquals("q-ssd-fallback", seenCompletionHeader.get());
            assertNull(threadContext.getHeader("x-query-id"));
            assertSame(io, seenIo.get());
            assertSame(lease, seenLease.get());
            assertSame(cancelled, seenCancelled.get());
            assertSame(observer, seenObserver.get());
        }
    }

    public void testOversizeSpillAdmissionRetiresResidentPrefixAndRefusalKeepsIt() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings tinyHeap = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "64kb")
            .put("esql.external.cache.listing.ttl", "60s")
            .build();
        List<StorageEntry> p1 = new ArrayList<>();
        List<StorageEntry> p2 = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            p1.add(new StorageEntry(StoragePath.of("s3://bucket/prefix-retire/p=1/a-" + i + ".parquet"), 10, Instant.EPOCH));
        }
        for (int i = 0; i < 10; i++) {
            p2.add(new StorageEntry(StoragePath.of("s3://bucket/prefix-retire/p=2/b-" + i + ".parquet"), 10, Instant.EPOCH));
        }
        FileList large = makeCompactListing("prefix-retire", 400);

        // Accepted oversize spill must retire the resident prefix so the old token cannot promote.
        try (
            DiskSlabByteCache disk = newTestDiskCache(createTempDir(), clockNanos);
            ExternalSourceCacheService service = new ExternalSourceCacheService(tinyHeap, clockNanos::get, true)
        ) {
            service.attachDiskByteCache(disk, () -> 10_000);
            assertTrue(large.estimatedBytes() > service.listingMaxEntryBytes());
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/prefix-retire/*.parquet", "ep1", "", Map.of(), "unbounded");
            long gen = service.captureListingGeneration(key);
            long chain = service.publishPrefixListingIfLonger(key, p1, "t1", 10, gen);
            assertTrue(chain > 0L);
            assertNotNull(service.getPrefixListingIfPresent(key));

            assertEquals(400, service.getOrComputeListing(key, k -> large).fileCount());
            assertNull("accepted oversize spill must retire resident prefix", service.getPrefixListingIfPresent(key));
            assertFalse(service.promotePrefixToCompleteListing(key, "t1", p2, chain, 20L, 10_000, 10_000, entries -> large));
            disk.awaitPendingWritesForTests(5_000);
            assertEquals(1, disk.indexSize());
        }

        // Refused oversize spill must keep the resident prefix intact.
        try (
            DiskSlabByteCache disk = newTestDiskCache(createTempDir(), clockNanos, 100L);
            ExternalSourceCacheService service = new ExternalSourceCacheService(tinyHeap, clockNanos::get, true)
        ) {
            service.attachDiskByteCache(disk, () -> 10_000);
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/prefix-keep/*.parquet", "ep1", "", Map.of(), "unbounded");
            long gen = service.captureListingGeneration(key);
            long chain = service.publishPrefixListingIfLonger(key, p1, "t2", 10, gen);
            assertTrue(chain > 0L);

            assertEquals(400, service.getOrComputeListing(key, k -> large).fileCount());
            ExternalSourceCacheService.PrefixListingEntry retained = service.getPrefixListingIfPresent(key);
            assertNotNull("refused oversize spill must keep resident prefix", retained);
            assertEquals(p1.size(), retained.entries().size());
            disk.awaitPendingWritesForTests(5_000);
            assertEquals(0, disk.indexSize());
        }
    }

    public void testProducerBudgetChargesPartitionMetadataAndRefusesSpill() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings tinyHeap = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "64kb")
            .put("esql.external.cache.listing.ttl", "60s")
            .build();
        String pattern = "s3://bucket/pm-budget/" + "**" + "/*.parquet";
        List<StorageEntry> entries = new ArrayList<>(400);
        for (int i = 0; i < 400; i++) {
            String path = "s3://bucket/pm-budget/c0="
                + i
                + "/c1=v"
                + (i % 7)
                + "/c2=v"
                + (i % 5)
                + "/c3=v"
                + (i % 3)
                + "/c4=v"
                + (i % 11)
                + "/c5=v"
                + (i % 13)
                + "/c6=v"
                + (i % 17)
                + "/c7=v"
                + (i % 19)
                + "/part-"
                + i
                + ".parquet";
            entries.add(new StorageEntry(StoragePath.of(path), 100L + i, Instant.ofEpochMilli(1_700_000_000L + i)));
        }
        FileList withMeta = GlobExpander.compactedListingOf(entries, pattern, HIVE_ON);
        assertNotNull("expected partition metadata to be detected", withMeta.partitionMetadata());
        long estimated = withMeta.estimatedBytes();
        long planning = withMeta.planningBytes();
        assertTrue("expected planningBytes > estimatedBytes, got " + planning + " <= " + estimated, planning > estimated);
        long budgetBetween = estimated + (planning - estimated) / 2L;

        try (
            DiskSlabByteCache disk = newTestDiskCache(createTempDir(), clockNanos, budgetBetween);
            ExternalSourceCacheService service = new ExternalSourceCacheService(tinyHeap, clockNanos::get, true)
        ) {
            service.attachDiskByteCache(disk, () -> 10_000);
            assertTrue(estimated > service.listingMaxEntryBytes());
            ListingCacheKey key = ListingCacheKey.build("s3", "bucket", "/pm-budget/*.parquet", "ep1", "", Map.of(), "unbounded");
            assertEquals(400, service.getOrComputeListing(key, k -> withMeta).fileCount());
            disk.awaitPendingWritesForTests(5_000);
            assertEquals(0, disk.indexSize());
            assertTrue("expected spill refused by producer budget", disk.drops() >= 1L);
        }
    }

    public void testSsdRestoredEntrySkipsDuplicateEvictionSpillAndRespillsWhenMissing() throws Exception {
        AtomicLong clockNanos = new AtomicLong(0L);
        Settings smallHeap = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "64kb")
            .put("esql.external.cache.listing.ttl", "60s")
            .build();
        try (
            DiskSlabByteCache disk = newTestDiskCache(createTempDir(), clockNanos);
            ExternalSourceCacheService service = new ExternalSourceCacheService(smallHeap, clockNanos::get, true)
        ) {
            service.attachDiskByteCache(disk, () -> 10_000);
            int perListing = 80;
            FileList target = makeCompactListing("dedup-spill", perListing);
            assertTrue(target.estimatedBytes() <= service.listingMaxEntryBytes());
            ListingCacheKey targetKey = ListingCacheKey.build("s3", "bucket", "/dedup-spill/*.parquet", "ep1", "", Map.of(), "unbounded");
            Object diskKey = ExternalSourceCacheService.listingDiskKeyForTests(targetKey);

            // 1. Fresh compute -> heap -> prefix eviction spills once to SSD.
            service.getOrComputeListing(targetKey, k -> target);
            assertNotNull(service.getListingIfPresent(targetKey));
            evictListingWithPrefixes(service, "r1", 20, 12);
            disk.awaitPendingWritesForTests(5_000);
            assertEquals(0L, disk.pendingWriteBytes());
            assertEquals(0, disk.pendingStreamingProducers());
            assertNull(service.getListingIfPresent(targetKey));
            assertEquals(1L, service.listingSpillsQueuedForTests());
            assertEquals(1L, disk.writes());
            assertEquals(1, disk.indexSize());

            // 2. SSD -> heap -> evict while original SSD slot is still live must skip re-encode and rewrite.
            try (DiskSlabByteCache.ReadLease originalLease = disk.tryAcquireMetadataRead(diskKey)) {
                assertNotNull(originalLease);
                AtomicInteger loaderCalls = new AtomicInteger();
                FileList restored = service.getOrComputeListing(targetKey, k -> {
                    loaderCalls.incrementAndGet();
                    return target;
                });
                assertEquals(0, loaderCalls.get());
                assertEquals(perListing, restored.fileCount());
                assertNotNull(service.getListingIfPresent(targetKey));

                evictListingWithPrefixes(service, "r2", 20, 12);
                disk.awaitPendingWritesForTests(5_000);
                assertEquals(0L, disk.pendingWriteBytes());
                assertEquals(0, disk.pendingStreamingProducers());
                assertNull(service.getListingIfPresent(targetKey));
                assertEquals(1L, service.listingSpillsQueuedForTests());
                assertEquals(1L, disk.writes());
                assertTrue("original SSD slot must remain live without rewrite", disk.isLeaseCurrent(originalLease));
            }

            // 3. SSD -> heap -> SSD slot removed while resident -> eviction must re-spill unexpired listing.
            AtomicInteger loaderCalls = new AtomicInteger();
            FileList restoredAgain = service.getOrComputeListing(targetKey, k -> {
                loaderCalls.incrementAndGet();
                return target;
            });
            assertEquals(0, loaderCalls.get());
            assertEquals(perListing, restoredAgain.fileCount());
            assertNotNull(service.getListingIfPresent(targetKey));

            disk.invalidate(diskKey);
            try (DiskSlabByteCache.ReadLease unexpected = disk.tryAcquireMetadataRead(diskKey)) {
                assertNull(unexpected);
            }

            evictListingWithPrefixes(service, "r3", 20, 12);
            disk.awaitPendingWritesForTests(5_000);
            assertEquals(0L, disk.pendingWriteBytes());
            assertEquals(0, disk.pendingStreamingProducers());
            assertNull(service.getListingIfPresent(targetKey));
            assertEquals(2L, service.listingSpillsQueuedForTests());
            assertEquals(2L, disk.writes());
            assertEquals(1, disk.indexSize());

            // 4. Direct equal-ticket duplicate commit must be rejected by DiskSlabByteCache publish fence.
            try (DiskSlabByteCache.ReadLease respilledLease = disk.tryAcquireMetadataRead(diskKey)) {
                assertNotNull(respilledLease);
                int encodedLen = CompactListingCodec.computeEncodedLength(target);
                assertTrue(
                    disk.offerStreamingAsync(
                        diskKey,
                        encodedLen,
                        target.estimatedBytes(),
                        true,
                        clockNanos.get() + TimeUnit.SECONDS.toNanos(60),
                        respilledLease.ticket(),
                        null,
                        sink -> CompactListingCodec.writeTo(target, sink::write)
                    )
                );
                disk.awaitPendingWritesForTests(5_000);
                assertEquals(0L, disk.pendingWriteBytes());
                assertEquals(0, disk.pendingStreamingProducers());
                assertEquals(2L, disk.writes());
                assertTrue("equal-ticket duplicate must not replace live slot", disk.isLeaseCurrent(respilledLease));
            }

            // Final SSD read succeeds with zero origin calls.
            AtomicInteger finalLoaderCalls = new AtomicInteger();
            assertEquals(perListing, service.getOrComputeListing(targetKey, k -> {
                finalLoaderCalls.incrementAndGet();
                return target;
            }).fileCount());
            assertEquals(0, finalLoaderCalls.get());
        }
    }

    private static void evictListingWithPrefixes(ExternalSourceCacheService service, String round, int keyCount, int entriesPerPrefix) {
        for (int i = 0; i < keyCount; i++) {
            ListingCacheKey pKey = ListingCacheKey.build(
                "s3",
                "bucket",
                "/pfx-" + round + "-" + i + "/*.parquet",
                "ep1",
                "",
                Map.of(),
                "unbounded"
            );
            List<StorageEntry> entries = new ArrayList<>(entriesPerPrefix);
            for (int j = 0; j < entriesPerPrefix; j++) {
                entries.add(
                    new StorageEntry(
                        StoragePath.of("s3://bucket/pfx-" + round + "-" + i + "/part-" + j + ".parquet"),
                        100L + j,
                        Instant.EPOCH
                    )
                );
            }
            long gen = service.captureListingGeneration(pKey);
            assertTrue(
                "expected prefix filler admitted for " + round + "-" + i,
                service.publishPrefixListingIfLonger(pKey, entries, "tok-" + round + "-" + i, entries.size(), gen) > 0L
            );
        }
    }
}
