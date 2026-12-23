/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.Build;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.OnlinePrewarmingService;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.DatasetMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.gateway.GatewayService;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.FixedExecutorBuilder;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.watcher.common.stats.Counters;
import org.elasticsearch.xpack.encryption.spi.EncryptedData;
import org.elasticsearch.xpack.encryption.spi.EncryptionService;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.cache.CacheInsertionObserver;
import org.elasticsearch.xpack.esql.datasources.cache.DatasetIdentity;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalByteCache;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.cache.ListingCacheKey;
import org.elasticsearch.xpack.esql.datasources.cache.ParsedFooterCache;
import org.elasticsearch.xpack.esql.datasources.cache.RecentUseHintStore;
import org.elasticsearch.xpack.esql.datasources.cache.SchemaCacheEntry;
import org.elasticsearch.xpack.esql.datasources.cache.SchemaCacheKey;
import org.elasticsearch.xpack.esql.datasources.cache.StorageProviderCache;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceUsageAccumulator;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Unit tests for {@link DatasetWarmingService} covering startup MRU warming, first-use prewarming
 * with cooldown, diff-on-listing (including >4096 cutoff and canonical keys), newest-N selection,
 * pre-dispatch request/byte budgets, fill-ratio/TTL/error/throttle/breaker stops, and active abort
 * cancellation liveness.
 */
public class DatasetWarmingServiceTests extends ESTestCase {

    static final String IO_POOL = "esql_external_io_test";
    static final StorageIdentity STUB_IDENTITY = new StorageIdentity() {};

    static final EncryptionService PASS_THROUGH_ENCRYPTION = new EncryptionService() {
        @Override
        public EncryptedData encrypt(byte[] bytes) {
            return new EncryptedData("test-key", bytes.clone());
        }

        @Override
        public byte[] decrypt(EncryptedData encryptedData) {
            return encryptedData.payload();
        }
    };

    public void testSettingsDefaultsAndValidation() {
        Settings defaults = Settings.EMPTY;
        assertFalse(ExternalSourceCacheSettings.WARMING_ENABLED.get(defaults));
        assertEquals(TimeValue.ZERO, ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.get(defaults));
        assertEquals(128, ExternalSourceCacheSettings.WARMING_MAX_FILES_PER_DATASET.get(defaults).intValue());
        assertEquals(500, ExternalSourceCacheSettings.WARMING_MAX_REQUESTS.get(defaults).intValue());
        assertEquals(Build.current().isSnapshot(), ExternalSourceCacheSettings.WARMING_FEATURE_FLAG.isEnabled());

        assertThat(ExternalSourceCacheSettings.settings(), hasItem(ExternalSourceCacheSettings.WARMING_ENABLED));
        assertThat(ExternalSourceCacheSettings.settings(), hasItem(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL));
        assertThat(ExternalSourceCacheSettings.settings(), hasItem(ExternalSourceCacheSettings.WARMING_MAX_FILES_PER_DATASET));
        assertThat(ExternalSourceCacheSettings.settings(), hasItem(ExternalSourceCacheSettings.WARMING_MAX_REQUESTS));

        expectThrows(
            IllegalArgumentException.class,
            () -> ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.get(
                Settings.builder().put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "-1s").build()
            )
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> ExternalSourceCacheSettings.WARMING_MAX_FILES_PER_DATASET.get(
                Settings.builder().put(ExternalSourceCacheSettings.WARMING_MAX_FILES_PER_DATASET.getKey(), 0).build()
            )
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> ExternalSourceCacheSettings.WARMING_MAX_REQUESTS.get(
                Settings.builder().put(ExternalSourceCacheSettings.WARMING_MAX_REQUESTS.getKey(), 100_001).build()
            )
        );
    }

    public void testActiveOnlyPollingWarmsNewlyArrivedFilesAfterListingTtlAndSkipsIdleDatasets() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "1m").build();
        TestPollScheduler pollScheduler = new TestPollScheduler();
        try (Fixture fixture = new Fixture(settings, null, pollScheduler)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsActive = dataset("ds_active", "src1", "s3://bucket/active/*.parquet", true);
            Dataset dsIdle = dataset("ds_idle", "src1", "s3://bucket/idle/*.parquet", true);
            Dataset dsNeverQueried = dataset("ds_unqueried", "src1", "s3://bucket/unqueried/*.parquet", true);
            setMultipleDatasets(fixture, Map.of("ds_active", dsActive, "ds_idle", dsIdle, "ds_unqueried", dsNeverQueried));

            fixture.putFile("s3://bucket/active/f1.parquet", 1_000L, "v1");
            fixture.putFile("s3://bucket/idle/i1.parquet", 1_000L, "vi1");
            fixture.putFile("s3://bucket/unqueried/u1.parquet", 1_000L, "vu1");

            fixture.service.start();
            assertEquals(1, pollScheduler.pendingCount());
            assertEquals(TimeValue.timeValueMinutes(1), pollScheduler.lastDelay());

            // Query ds_idle first, then advance 26m and query ds_active.
            fixture.service.onQueryUseDataset("ds_idle", "parquet");
            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, hasItem("s3://bucket/idle/i1.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
            fixture.clock.addAndGet(TimeValue.timeValueMinutes(26).millis());
            fixture.service.onQueryUseDataset("ds_active", "parquet");
            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, hasItem("s3://bucket/active/f1.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
            fixture.reader.warmedPaths.clear();
            int listCallsBeforePoll = fixture.storage.listCalls.get();

            // Advance 2m (< 5m LISTING_TTL since ds_active was warmed, while ds_idle is now 28m old — still < 30m,
            // wait: ds_idle was warmed 28m ago > 5m LISTING_TTL so keep ds_idle > 30m before first poll).
            // Advance 5m01s from ds_active query: ds_active is 5m01s old (active <= 30m, > 5m LISTING_TTL);
            // ds_idle is 31m01s old (idle > 30m).
            fixture.putFile("s3://bucket/active/f2.parquet", 2_000L, "v2");
            fixture.putFile("s3://bucket/idle/i2.parquet", 2_000L, "vi2");
            fixture.clock.addAndGet(TimeValue.timeValueMinutes(5).millis() + 1_000L);

            pollScheduler.fireNext();

            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/active/f2.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
            assertEquals("only ds_active must be re-listed", listCallsBeforePoll + 1, fixture.storage.listCalls.get());

            // A second poll tick 1m later (< 5m LISTING_TTL) must perform zero storage requests.
            fixture.clock.addAndGet(TimeValue.timeValueMinutes(1).millis());
            pollScheduler.fireNext();
            assertBusy(() -> assertEquals(1, pollScheduler.pendingCount()));
            assertEquals(listCallsBeforePoll + 1, fixture.storage.listCalls.get());
        }
    }

    public void testPollingDynamicRescheduleDisableAndCloseCancelCleanly() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "5m").build();
        TestPollScheduler pollScheduler = new TestPollScheduler();
        ScheduledPollTask staleTask;
        try (Fixture fixture = new Fixture(settings, null, pollScheduler)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset ds = dataset("ds_dyn", "src1", "s3://bucket/dyn/*.parquet", true);
            fixture.setClusterMetadata(ds, src1);
            fixture.putFile("s3://bucket/dyn/f1.parquet", 1_000L, "v1");

            fixture.service.start();
            assertEquals(1, pollScheduler.pendingCount());
            assertEquals(TimeValue.timeValueMinutes(5), pollScheduler.lastDelay());

            fixture.service.onQueryUseDataset("ds_dyn", "parquet");
            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/dyn/f1.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
            int listsAfterFirstUse = fixture.storage.listCalls.get();

            // Dynamic reschedule 5m -> 1m cancels the 5m task and schedules 1m.
            ScheduledPollTask old5m = pollScheduler.lastTask();
            fixture.updateClusterSettings(Settings.builder().put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "1m").build());
            assertTrue("previous poll task must be cancelled on reschedule", old5m.cancelled.get());
            assertEquals(1, pollScheduler.pendingCount());
            assertEquals(TimeValue.timeValueMinutes(1), pollScheduler.lastDelay());

            // Dynamic poll_interval = 0s cancels polling; firing stale runnable does zero work and does not reschedule.
            ScheduledPollTask active1m = pollScheduler.lastTask();
            fixture.updateClusterSettings(Settings.builder().put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "0s").build());
            assertTrue("poll task must be cancelled when poll_interval set to 0s", active1m.cancelled.get());
            assertEquals(0, pollScheduler.pendingCount());
            fixture.clock.addAndGet(TimeValue.timeValueMinutes(6).millis());
            active1m.command.run();
            assertEquals(0, pollScheduler.pendingCount());
            assertEquals(listsAfterFirstUse, fixture.storage.listCalls.get());

            // Re-enable poll_interval = 1m, then disable warming.enabled = false -> cancels poll cleanly.
            fixture.updateClusterSettings(Settings.builder().put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "1m").build());
            assertEquals(1, pollScheduler.pendingCount());
            ScheduledPollTask reenabled = pollScheduler.lastTask();
            fixture.updateClusterSettings(Settings.builder().put(ExternalSourceCacheSettings.WARMING_ENABLED.getKey(), false).build());
            assertTrue("poll task must be cancelled when warming.enabled set to false", reenabled.cancelled.get());
            assertEquals(0, pollScheduler.pendingCount());

            // Re-enable warming.enabled = true -> polling resumes; then close() cancels it.
            fixture.updateClusterSettings(Settings.builder().put(ExternalSourceCacheSettings.WARMING_ENABLED.getKey(), true).build());
            assertEquals(1, pollScheduler.pendingCount());
            staleTask = pollScheduler.lastTask();
        }
        assertTrue("close() must cancel scheduled poll task", staleTask.cancelled.get());
        assertEquals(0, pollScheduler.pendingCount());
        // Invoking the captured runnable post-close must be a safe no-op without throwing or rescheduling.
        staleTask.command.run();
        assertEquals(0, pollScheduler.pendingCount());
    }

    public void testPollIntervalZeroMidBatchStopsRemainingTargetsFromIssuingLists() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "1m").build();
        TestPollScheduler pollScheduler = new TestPollScheduler();
        CountDownLatch startupMruDone = new CountDownLatch(1);
        AtomicBoolean trackingStartupMru = new AtomicBoolean(true);
        try (Fixture fixture = new Fixture(settings, delegate -> wrapIoExecute(delegate, command -> {
            // setRecovered(true) schedules runStartupMruBatch asynchronously; await it while hintStore is empty
            // so it cannot later enter drainTargetsSequentially and prematurely trip batchDrained.
            if (trackingStartupMru.compareAndSet(true, false)) {
                delegate.execute(() -> {
                    try {
                        command.run();
                    } finally {
                        startupMruDone.countDown();
                    }
                });
            } else {
                delegate.execute(command);
            }
        }), pollScheduler)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset ds1 = dataset("ds_batch1", "src1", "s3://bucket/b1/*.parquet", true);
            Dataset ds2 = dataset("ds_batch2", "src1", "s3://bucket/b2/*.parquet", true);
            setMultipleDatasets(fixture, Map.of("ds_batch1", ds1, "ds_batch2", ds2));
            fixture.putFile("s3://bucket/b1/f1.parquet", 1_000L, "v1");
            fixture.putFile("s3://bucket/b2/f1.parquet", 1_000L, "v1");

            fixture.service.start();
            fixture.setRecovered(true);
            assertTrue("startup MRU check did not finish", startupMruDone.await(10, TimeUnit.SECONDS));
            fixture.service.onQueryUseDataset("ds_batch2", "parquet");
            fixture.clock.addAndGet(10L);
            fixture.service.onQueryUseDataset("ds_batch1", "parquet");
            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, hasSize(2));
                assertEquals(0, fixture.service.activeWarmCount());
            });
            fixture.reader.warmedPaths.clear();

            fixture.putFile("s3://bucket/b1/f2.parquet", 2_000L, "v2");
            fixture.putFile("s3://bucket/b2/f2.parquet", 2_000L, "v2");
            fixture.clock.addAndGet(TimeValue.timeValueMinutes(5).millis() + 1_000L);
            int listCallsBeforePoll = fixture.storage.listCalls.get();

            // When target 1 in the poll batch enters listing, dynamically set poll_interval = 0s.
            AtomicBoolean cancelledMidBatch = new AtomicBoolean();
            CountDownLatch batchDrained = new CountDownLatch(1);
            fixture.service.setOnBatchDrainCompleteForTests(batchDrained::countDown);
            fixture.storage.onListHook = () -> {
                if (cancelledMidBatch.compareAndSet(false, true)) {
                    fixture.updateClusterSettings(
                        Settings.builder().put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "0s").build()
                    );
                }
            };

            pollScheduler.fireNext();

            assertTrue("poll batch continuation did not drain", batchDrained.await(10, TimeUnit.SECONDS));
            fixture.service.setOnBatchDrainCompleteForTests(null);
            fixture.storage.onListHook = null;
            assertTrue(cancelledMidBatch.get());
            assertEquals(0, fixture.service.activeWarmCount());
            assertEquals(
                "poll_interval=0 mid-batch must stop ds_batch2 from listing",
                listCallsBeforePoll + 1,
                fixture.storage.listCalls.get()
            );
            assertEquals(0, pollScheduler.pendingCount());
        }
    }

    public void testPollCancelledBetweenListingAndFooterDispatchPreservesBaselineAndWarmsDeltaOnResume() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "1m").build();
        TestPollScheduler pollScheduler = new TestPollScheduler();
        CountDownLatch startupMruDone = new CountDownLatch(1);
        AtomicBoolean trackingStartupMru = new AtomicBoolean(true);
        try (Fixture fixture = new Fixture(settings, delegate -> wrapIoExecute(delegate, command -> {
            // setRecovered(true) schedules runStartupMruBatch asynchronously; await it while hintStore is empty
            // so it cannot later enter drainTargetsSequentially and prematurely trip cancelledBatchDrained.
            if (trackingStartupMru.compareAndSet(true, false)) {
                delegate.execute(() -> {
                    try {
                        command.run();
                    } finally {
                        startupMruDone.countDown();
                    }
                });
            } else {
                delegate.execute(command);
            }
        }), pollScheduler)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset ds = dataset("ds_delta", "src1", "s3://bucket/delta/*.parquet", true);
            fixture.setClusterMetadata(ds, src1);
            fixture.putFile("s3://bucket/delta/f1.parquet", 1_000L, "v1");

            fixture.service.start();
            fixture.setRecovered(true);
            assertTrue("startup MRU check did not finish", startupMruDone.await(10, TimeUnit.SECONDS));
            fixture.service.onQueryUseDataset("ds_delta", "parquet");
            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/delta/f1.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
            fixture.reader.warmedPaths.clear();

            // Add f2 and advance past LISTING_TTL so the poll re-lists {f1, f2}.
            fixture.putFile("s3://bucket/delta/f2.parquet", 2_000L, "v2");
            fixture.clock.addAndGet(TimeValue.timeValueMinutes(5).millis() + 1_000L);

            // Disable polling right after listing completes and before footer dispatch runs.
            AtomicBoolean cancelledBeforeFooterDispatch = new AtomicBoolean();
            CountDownLatch cancelledBatchDrained = new CountDownLatch(1);
            fixture.service.setOnBatchDrainCompleteForTests(cancelledBatchDrained::countDown);
            fixture.service.setBeforeFooterDispatchHookForTests(targetId -> {
                if ("dataset:ds_delta".equals(targetId) && cancelledBeforeFooterDispatch.compareAndSet(false, true)) {
                    fixture.updateClusterSettings(
                        Settings.builder().put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "0s").build()
                    );
                }
            });

            pollScheduler.fireNext();

            assertTrue("cancelled poll batch did not drain", cancelledBatchDrained.await(10, TimeUnit.SECONDS));
            fixture.service.setBeforeFooterDispatchHookForTests(null);
            fixture.service.setOnBatchDrainCompleteForTests(null);
            assertTrue(cancelledBeforeFooterDispatch.get());
            assertEquals(0, fixture.service.activeWarmCount());
            assertThat("cancelled poll must not warm f2", fixture.reader.warmedPaths, hasSize(0));
            assertEquals(0, pollScheduler.pendingCount());

            // Re-enable polling and run next poll: baseline {f1} was preserved so f2 must now warm.
            fixture.updateClusterSettings(Settings.builder().put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "1m").build());
            assertEquals(1, pollScheduler.pendingCount());
            fixture.clock.addAndGet(TimeValue.timeValueMinutes(1).millis());

            pollScheduler.fireNext();

            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/delta/f2.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
        }
    }

    public void testExternalCacheDisableAndReenableResumesPolling() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "1m").build();
        TestPollScheduler pollScheduler = new TestPollScheduler();
        try (Fixture fixture = new Fixture(settings, null, pollScheduler)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset ds = dataset("ds_cache_toggle", "src1", "s3://bucket/toggle/*.parquet", true);
            fixture.setClusterMetadata(ds, src1);
            fixture.putFile("s3://bucket/toggle/f1.parquet", 1_000L, "v1");

            fixture.service.start();
            assertEquals(1, pollScheduler.pendingCount());
            ScheduledPollTask initialTask = pollScheduler.lastTask();

            fixture.service.onQueryUseDataset("ds_cache_toggle", "parquet");
            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/toggle/f1.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
            fixture.reader.warmedPaths.clear();

            // Disable external cache -> poll task is cancelled and stale tick schedules nothing.
            fixture.cacheService.setEnabled(false);
            assertTrue("external cache disable must cancel scheduled poll", initialTask.cancelled.get());
            assertEquals(0, pollScheduler.pendingCount());
            initialTask.command.run();
            assertEquals(0, pollScheduler.pendingCount());

            // Re-enable external cache -> polling resumes cleanly and warms new files after LISTING_TTL.
            fixture.cacheService.setEnabled(true);
            assertEquals(1, pollScheduler.pendingCount());
            assertEquals(TimeValue.timeValueMinutes(1), pollScheduler.lastDelay());

            fixture.putFile("s3://bucket/toggle/f2.parquet", 2_000L, "v2");
            fixture.clock.addAndGet(TimeValue.timeValueMinutes(5).millis() + 1_000L);
            pollScheduler.fireNext();

            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, hasItem("s3://bucket/toggle/f2.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
        }
    }

    public void testPollingPreservesQueryRefreshedListingWithoutEvictionOrRedundantList() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "1m").build();
        TestPollScheduler pollScheduler = new TestPollScheduler();
        try (Fixture fixture = new Fixture(settings, null, pollScheduler)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset ds1 = dataset("ds_poll_a", "src1", "s3://bucket/pa/*.parquet", true);
            Dataset ds2 = dataset("ds_poll_b", "src1", "s3://bucket/pb/*.parquet", true);
            setMultipleDatasets(fixture, Map.of("ds_poll_a", ds1, "ds_poll_b", ds2));
            fixture.putFile("s3://bucket/pa/f1.parquet", 1_000L, "v1");
            fixture.putFile("s3://bucket/pb/f1.parquet", 1_000L, "v1");

            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_poll_b", "parquet");
            fixture.clock.addAndGet(10L);
            fixture.service.onQueryUseDataset("ds_poll_a", "parquet");
            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, hasSize(2));
                assertEquals(0, fixture.service.activeWarmCount());
            });
            fixture.reader.warmedPaths.clear();

            fixture.putFile("s3://bucket/pa/f2.parquet", 2_000L, "v2");
            fixture.putFile("s3://bucket/pb/f2.parquet", 2_000L, "v2");
            fixture.clock.addAndGet(TimeValue.timeValueMinutes(5).millis() + 1_000L);

            int listsBeforePoll = fixture.storage.listCalls.get();
            AtomicBoolean queryRefreshedB = new AtomicBoolean();
            AtomicInteger listsAfterQueryRefresh = new AtomicInteger();

            // Between poll selection (which picked ds_poll_a and ds_poll_b) and ds_poll_b dispatch,
            // a live query refreshes ds_poll_b. Poll must reuse ds_poll_b's fresh listing with 0 extra LISTs.
            fixture.service.setResolveTargetHookForTests(targetId -> {
                if ("dataset:ds_poll_a".equals(targetId) && queryRefreshedB.compareAndSet(false, true)) {
                    try {
                        ExternalSourceResolver queryResolver = new ExternalSourceResolver(
                            fixture.threadPool.executor(ThreadPool.Names.GENERIC),
                            fixture.module,
                            settings,
                            fixture.cacheService,
                            null,
                            ExternalSourceResolver.DEFAULT_METADATA_READ_CONCURRENCY,
                            null,
                            null,
                            null,
                            null,
                            null,
                            fixture.listingService
                        );
                        ExternalSourceSpec specB = new ExternalSourceSpec(ds2.resource(), DatasetRewriter.datasetConfig(src1, ds2));
                        CountDownLatch done = new CountDownLatch(1);
                        AtomicReference<Throwable> err = new AtomicReference<>();
                        queryResolver.resolve(
                            List.of(specB),
                            null,
                            null,
                            null,
                            null,
                            null,
                            false,
                            ActionListener.wrap(r -> done.countDown(), e -> {
                                err.set(e);
                                done.countDown();
                            })
                        );
                        assertTrue(done.await(10, TimeUnit.SECONDS));
                        if (err.get() != null) {
                            throw new RuntimeException(err.get());
                        }
                        listsAfterQueryRefresh.set(fixture.storage.listCalls.get());
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }
            });

            pollScheduler.fireNext();

            assertBusy(() -> {
                assertTrue(queryRefreshedB.get());
                assertThat(fixture.reader.warmedPaths, hasItem("s3://bucket/pa/f2.parquet"));
                assertThat(fixture.reader.warmedPaths, hasItem("s3://bucket/pb/f2.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
            assertEquals("query refresh of ds_poll_b must issue exactly 1 LIST", listsBeforePoll + 1, listsAfterQueryRefresh.get());
            assertEquals(
                "total LISTs across query refresh (ds_poll_b) + poll (ds_poll_a) must be 2, with 0 redundant LIST for ds_poll_b",
                listsBeforePoll + 2,
                fixture.storage.listCalls.get()
            );
        }
    }

    public void testDisabledByDefaultPerformsNoStorageIo() throws Exception {
        Settings settings = baseSettings(false).build();
        try (Fixture fixture = new Fixture(settings)) {
            String path = "s3://bucket/a/*.parquet";
            fixture.putFile("s3://bucket/a/part-1.parquet", 100L, "v1");
            fixture.setClusterMetadata(dataset("ds1", "src1", path, true), dataSource("src1", "s3", true));
            fixture.hintStore.recordDataset("ds1", "parquet");

            fixture.service.start();
            fixture.service.onQueryUseDataset("ds1", "parquet");
            assertEquals(0, fixture.storage.listCalls.get());
            assertEquals(0, fixture.storage.readCalls.get());
            assertEquals(0L, cacheStat(fixture.cacheService, "listing_cache.count"));
        }
    }

    public void testStartupMruWarmsAfterRecoveryAndRespectsMaxFilesOrderAndNullVersionSkip() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceCacheSettings.WARMING_MAX_FILES_PER_DATASET.getKey(), 2).build();
        try (Fixture fixture = new Fixture(settings)) {
            fixture.putFile("s3://bucket/ds1/f1.parquet", 1_000L, "v1");
            fixture.putFile("s3://bucket/ds1/f2.parquet", 2_000L, "v2");
            fixture.putFile("s3://bucket/ds1/f3.parquet", 3_000L, "v3");
            fixture.putFile("s3://bucket/ds1/unversioned.parquet", 4_000L, null);
            fixture.putFile("s3://bucket/uri/u1.parquet", 5_000L, "vu1");

            fixture.setClusterMetadata(dataset("ds1", "src1", "s3://bucket/ds1/*.parquet", true), dataSource("src1", "s3", true));
            fixture.hintStore.recordUri(null, "s3://bucket/uri/u1.parquet", Map.of("format", "parquet"), "parquet");
            fixture.hintStore.recordDataset("ds1", "parquet");
            fixture.hintStore.recordDataset("ds1", "parquet");

            fixture.setRecovered(false);
            fixture.service.start();
            assertEquals(0, fixture.storage.listCalls.get());

            fixture.setRecovered(true);
            assertBusy(() -> {
                assertThat(cacheStat(fixture.cacheService, "listing_cache.count"), greaterThan(0L));
                assertThat(fixture.reader.warmedPaths, hasSize(3));
                assertEquals(0, fixture.service.activeWarmCount());
            });

            assertTrue(fixture.reader.warmedPaths.contains("s3://bucket/ds1/f3.parquet"));
            assertTrue(fixture.reader.warmedPaths.contains("s3://bucket/ds1/f2.parquet"));
            assertFalse(fixture.reader.warmedPaths.contains("s3://bucket/ds1/f1.parquet"));
            assertFalse(fixture.reader.warmedPaths.contains("s3://bucket/ds1/unversioned.parquet"));
            assertTrue(fixture.reader.warmedPaths.contains("s3://bucket/uri/u1.parquet"));

            int dsIdx = fixture.reader.warmedPaths.indexOf("s3://bucket/ds1/f3.parquet");
            int uriIdx = fixture.reader.warmedPaths.indexOf("s3://bucket/uri/u1.parquet");
            assertTrue("MRU dataset should warm before older URI", dsIdx < uriIdx);

            Counters counters = new Counters();
            DataSourceCounters.populate(fixture.accumulator(), counters);
            assertThat(counters.get("datasources.warming.entries.total.listing"), equalTo(1L));
            assertThat(counters.get("datasources.warming.entries.total.schema"), equalTo(5L));
            assertThat(counters.get("datasources.warming.entries.total.footer_bytes"), equalTo(3L));
            assertThat(counters.get("datasources.warming.entries.total.parsed_footer"), equalTo(3L));
            assertThat(counters.get("datasources.warming.requests.total"), greaterThan(0L));
        }
    }

    public void testFirstUsePrewarmAndCooldown() throws Exception {
        Settings settings = baseSettings(true).build();
        try (Fixture fixture = new Fixture(settings)) {
            fixture.putFile("s3://bucket/first/a.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dataset("ds_first", "src1", "s3://bucket/first/*.parquet", true), dataSource("src1", "s3", true));
            fixture.service.start();

            fixture.service.onQueryUseDataset("ds_first", "parquet");
            assertBusy(() -> {
                assertEquals(1, fixture.prewarmCalls.get());
                assertThat(fixture.reader.warmedPaths, hasSize(1));
                assertEquals(0, fixture.service.activeWarmCount());
            });

            fixture.service.onQueryUseDataset("ds_first", "parquet");
            assertEquals(1, fixture.prewarmCalls.get());

            fixture.clock.addAndGet(TimeValue.timeValueMinutes(5).millis() + 1_000L);
            fixture.service.onQueryUseDataset("ds_first", "parquet");
            assertEquals(2, fixture.prewarmCalls.get());
        }
    }

    public void testDiffOnListingWarmsOnlyNewlyAddedVersionedFiles() throws Exception {
        Settings settings = baseSettings(true).build();
        try (Fixture fixture = new Fixture(settings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsDiff = dataset("ds_diff", "src1", "s3://bucket/diff/*.parquet", true);
            fixture.putFile("s3://bucket/diff/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dsDiff, src1);
            fixture.service.start();

            fixture.service.onQueryUseDataset("ds_diff", "parquet");
            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, hasSize(1));
                assertEquals(0, fixture.service.activeWarmCount());
            });
            fixture.reader.warmedPaths.clear();

            fixture.putFile("s3://bucket/diff/f2.parquet", 2_000L, "v2");
            fixture.cacheService.setEnabled(false);
            fixture.cacheService.setEnabled(true);

            ExternalSourceResolver queryResolver = new ExternalSourceResolver(
                fixture.ioExecutor(),
                fixture.module,
                settings,
                fixture.cacheService,
                null,
                ExternalSourceResolver.DEFAULT_METADATA_READ_CONCURRENCY,
                null,
                null,
                null,
                null,
                null,
                fixture.listingService
            );
            ExternalSourceSpec spec = new ExternalSourceSpec(dsDiff.resource(), DatasetRewriter.datasetConfig(src1, dsDiff));
            PlainActionFuture<ExternalSourceResolution> fut = new PlainActionFuture<>();
            queryResolver.resolve(List.of(spec), null, null, null, null, null, false, fut);
            fut.get(10, TimeUnit.SECONDS);

            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/diff/f2.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
        }
    }

    public void testPollReschedulesWhenIoExecutorRejectsTick() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "1m").build();
        TestPollScheduler pollScheduler = new TestPollScheduler();
        AtomicBoolean rejectOnce = new AtomicBoolean(false);
        try (Fixture fixture = new Fixture(settings, delegate -> new ExecutorService() {
            @Override
            public void shutdown() {
                delegate.shutdown();
            }

            @Override
            public List<Runnable> shutdownNow() {
                return delegate.shutdownNow();
            }

            @Override
            public boolean isShutdown() {
                return delegate.isShutdown();
            }

            @Override
            public boolean isTerminated() {
                return delegate.isTerminated();
            }

            @Override
            public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
                return delegate.awaitTermination(timeout, unit);
            }

            @Override
            public <T> Future<T> submit(Callable<T> task) {
                return delegate.submit(task);
            }

            @Override
            public <T> Future<T> submit(Runnable task, T result) {
                return delegate.submit(task, result);
            }

            @Override
            public Future<?> submit(Runnable task) {
                return delegate.submit(task);
            }

            @Override
            public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks) throws InterruptedException {
                return delegate.invokeAll(tasks);
            }

            @Override
            public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit)
                throws InterruptedException {
                return delegate.invokeAll(tasks, timeout, unit);
            }

            @Override
            public <T> T invokeAny(Collection<? extends Callable<T>> tasks) throws InterruptedException, ExecutionException {
                return delegate.invokeAny(tasks);
            }

            @Override
            public <T> T invokeAny(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit) throws InterruptedException,
                ExecutionException, TimeoutException {
                return delegate.invokeAny(tasks, timeout, unit);
            }

            @Override
            public void execute(Runnable command) {
                if (rejectOnce.compareAndSet(true, false)) {
                    throw new EsRejectedExecutionException("injected poll tick rejection");
                }
                delegate.execute(command);
            }
        }, pollScheduler)) {
            fixture.service.start();
            fixture.setRecovered(true);
            assertEquals(1, pollScheduler.pendingCount());

            rejectOnce.set(true);
            pollScheduler.fireNext();

            assertFalse("rejection should have been injected", rejectOnce.get());
            assertEquals("poll tick must reschedule after executor rejection", 1, pollScheduler.pendingCount());
        }
    }

    public void testDiffOnListingPreservesBaselineWhenDiffWarmFails() throws Exception {
        Settings settings = baseSettings(true).build();
        try (Fixture fixture = new Fixture(settings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsDiff = dataset("ds_diff_retry", "src1", "s3://bucket/diff_retry/*.parquet", true);
            fixture.putFile("s3://bucket/diff_retry/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dsDiff, src1);
            fixture.service.start();

            fixture.service.onQueryUseDataset("ds_diff_retry", "parquet");
            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, hasSize(1));
                assertEquals(0, fixture.service.activeWarmCount());
            });
            fixture.reader.warmedPaths.clear();

            fixture.putFile("s3://bucket/diff_retry/f2.parquet", 2_000L, "v2");
            CountDownLatch failedAttempt = new CountDownLatch(1);
            fixture.reader.discoverSplitRangesAsyncHook = obj -> {
                failedAttempt.countDown();
                throw new RuntimeException("transient diff warm failure");
            };
            fixture.cacheService.setEnabled(false);
            fixture.cacheService.setEnabled(true);

            ExternalSourceResolver queryResolver = new ExternalSourceResolver(
                fixture.ioExecutor(),
                fixture.module,
                settings,
                fixture.cacheService,
                null,
                ExternalSourceResolver.DEFAULT_METADATA_READ_CONCURRENCY,
                null,
                null,
                null,
                null,
                null,
                fixture.listingService
            );
            ExternalSourceSpec spec = new ExternalSourceSpec(dsDiff.resource(), DatasetRewriter.datasetConfig(src1, dsDiff));
            PlainActionFuture<ExternalSourceResolution> fut1 = new PlainActionFuture<>();
            queryResolver.resolve(List.of(spec), null, null, null, null, null, false, fut1);
            fut1.get(10, TimeUnit.SECONDS);

            assertTrue("diff warm did not run failed attempt", failedAttempt.await(10, TimeUnit.SECONDS));
            assertBusy(() -> assertEquals(0, fixture.service.activeWarmCount()));
            assertTrue("failed diff warm must not record f2 as warmed", fixture.reader.warmedPaths.isEmpty());

            // Clear failure and trigger another listing refresh: f2 must still be detected and warmed.
            fixture.reader.discoverSplitRangesAsyncHook = null;
            fixture.cacheService.setEnabled(false);
            fixture.cacheService.setEnabled(true);
            PlainActionFuture<ExternalSourceResolution> fut2 = new PlainActionFuture<>();
            queryResolver.resolve(List.of(spec), null, null, null, null, null, false, fut2);
            fut2.get(10, TimeUnit.SECONDS);

            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/diff_retry/f2.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
        }
    }

    public void testPollIntervalZeroRunsAbortHooksOffClusterApplierThread() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "1m").build();
        TestPollScheduler pollScheduler = new TestPollScheduler();
        try (Fixture fixture = new Fixture(settings, null, pollScheduler)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset ds = dataset("ds_poll_hook", "src1", "s3://bucket/poll_hook/*.parquet", true);
            fixture.putFile("s3://bucket/poll_hook/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(ds, src1);
            fixture.service.start();
            fixture.setRecovered(true);

            fixture.service.onQueryUseDataset("ds_poll_hook", "parquet");
            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, hasSize(1));
                assertEquals(0, fixture.service.activeWarmCount());
            });

            fixture.putFile("s3://bucket/poll_hook/f2.parquet", 2_000L, "v2");
            fixture.clock.addAndGet(TimeValue.timeValueMinutes(5).millis() + 1_000L);

            CountDownLatch inPollList = new CountDownLatch(1);
            CountDownLatch releaseList = new CountDownLatch(1);
            CountDownLatch hookRan = new CountDownLatch(1);
            AtomicReference<Thread> hookThread = new AtomicReference<>();
            fixture.storage.onListHook = () -> {
                try (Releasable ignored = StorageRetryCancellation.registerCancel(() -> {
                    hookThread.set(Thread.currentThread());
                    hookRan.countDown();
                    releaseList.countDown();
                })) {
                    inPollList.countDown();
                    try {
                        releaseList.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            };

            pollScheduler.fireNext();
            assertTrue("poll run did not enter listing", inPollList.await(10, TimeUnit.SECONDS));

            Thread callerThread = Thread.currentThread();
            fixture.updateClusterSettings(Settings.builder().put(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.getKey(), "0s").build());

            assertTrue("abort hook did not execute", hookRan.await(10, TimeUnit.SECONDS));
            assertNotSame("abort hook must run off cluster-applier thread", callerThread, hookThread.get());
            assertBusy(() -> assertEquals(0, fixture.service.activeWarmCount()));
        }
    }

    public void testDiffOnListingSkipsUnchangedFilesBeyond4096SnapshotCutoff() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 10_000)
            .put(ExternalSourceSettings.MAX_LISTED_OBJECTS.getKey(), 10_000)
            .put(ExternalSourceCacheSettings.CACHE_SIZE.getKey(), "64mb")
            .build();
        try (Fixture fixture = new Fixture(settings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsLarge = dataset("ds_large", "src1", "s3://bucket/large/*.parquet", true);
            for (int i = 0; i < 4097; i++) {
                String path = String.format(Locale.ROOT, "s3://bucket/large/f%04d.parquet", i);
                fixture.putFile(path, 1_000L + i, "v" + i);
            }
            fixture.setClusterMetadata(dsLarge, src1);
            fixture.service.start();

            // Seed initial snapshot via live resolve (first refresh records snapshot without diffing).
            fixture.hintStore.recordDataset("ds_large", "parquet");
            ExternalSourceResolver queryResolver = new ExternalSourceResolver(
                fixture.ioExecutor(),
                fixture.module,
                settings,
                fixture.cacheService,
                null,
                ExternalSourceResolver.DEFAULT_METADATA_READ_CONCURRENCY,
                null,
                null,
                null,
                null,
                null,
                fixture.listingService
            );
            ExternalSourceSpec spec = new ExternalSourceSpec(dsLarge.resource(), DatasetRewriter.datasetConfig(src1, dsLarge));
            CountDownLatch refresh1 = new CountDownLatch(1);
            fixture.service.setOnListingRefreshHandledForTests(refresh1::countDown);
            PlainActionFuture<ExternalSourceResolution> fut1 = new PlainActionFuture<>();
            queryResolver.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, false, fut1);
            fut1.get(10, TimeUnit.SECONDS);
            assertTrue("initial listing refresh did not finish", refresh1.await(10, TimeUnit.SECONDS));

            // Re-list exact same 4097 files: oldest file f0000 is outside top-4096 but < cutoff, so 0 files should warm.
            fixture.cacheService.setEnabled(false);
            fixture.cacheService.setEnabled(true);
            fixture.reader.warmedPaths.clear();
            CountDownLatch refresh2 = new CountDownLatch(1);
            fixture.service.setOnListingRefreshHandledForTests(refresh2::countDown);
            PlainActionFuture<ExternalSourceResolution> fut2 = new PlainActionFuture<>();
            queryResolver.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, false, fut2);
            fut2.get(10, TimeUnit.SECONDS);
            assertTrue("re-list refresh did not finish", refresh2.await(10, TimeUnit.SECONDS));
            fixture.service.setOnListingRefreshHandledForTests(null);
            assertBusy(() -> assertEquals(0, fixture.service.activeWarmCount()));
            assertThat("unchanged 4097-file re-list must warm 0 files", fixture.reader.warmedPaths, hasSize(0));

            // Add 1 genuinely new file (#4097) with newer mtime: only that file should warm.
            fixture.putFile("s3://bucket/large/f4097.parquet", 10_000L, "v4097");
            fixture.cacheService.setEnabled(false);
            fixture.cacheService.setEnabled(true);
            PlainActionFuture<ExternalSourceResolution> fut3 = new PlainActionFuture<>();
            queryResolver.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, false, fut3);
            fut3.get(10, TimeUnit.SECONDS);
            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/large/f4097.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
        }
    }

    public void testDiffOnListingUsesCanonicalKeyAcrossBoundedToUnboundedTransition() throws Exception {
        Settings settings = baseSettings(true).build();
        try (Fixture fixture = new Fixture(settings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsCanon = new Dataset(
                "ds_canon",
                new DataSourceReference("src1"),
                "s3://bucket/canon/*.parquet",
                null,
                Map.of("schema_resolution", "first_file_wins"),
                null,
                true
            );
            fixture.putFile("s3://bucket/canon/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dsCanon, src1);
            fixture.service.start();
            fixture.hintStore.recordDataset("ds_canon", "parquet");

            ExternalSourceResolver queryResolver = new ExternalSourceResolver(
                fixture.ioExecutor(),
                fixture.module,
                settings,
                fixture.cacheService,
                null,
                ExternalSourceResolver.DEFAULT_METADATA_READ_CONCURRENCY,
                null,
                null,
                null,
                null,
                null,
                fixture.listingService
            );
            ExternalSourceSpec spec = new ExternalSourceSpec(dsCanon.resource(), DatasetRewriter.datasetConfig(src1, dsCanon));

            // 1. Bounded query (demand.requiresStats == false) with complete listing (1 file < sample_size=20)
            // must emit RefreshedListing under the canonical UNBOUNDED key.
            CountDownLatch boundedRefresh = new CountDownLatch(1);
            fixture.service.setOnListingRefreshHandledForTests(boundedRefresh::countDown);
            PlainActionFuture<ExternalSourceResolution> boundedFut = new PlainActionFuture<>();
            queryResolver.resolve(List.of(spec), null, null, Set.of(), Set.of(), null, false, boundedFut);
            boundedFut.get(10, TimeUnit.SECONDS);
            assertTrue("bounded listing refresh did not finish", boundedRefresh.await(10, TimeUnit.SECONDS));
            fixture.service.setOnListingRefreshHandledForTests(null);
            assertBusy(() -> assertEquals(0, fixture.service.activeWarmCount()));

            // 2. Add f2, invalidate cache, run UNBOUNDED stats query: must diff against bounded-seeded snapshot and warm f2!
            fixture.putFile("s3://bucket/canon/f2.parquet", 2_000L, "v2");
            fixture.cacheService.setEnabled(false);
            fixture.cacheService.setEnabled(true);
            fixture.reader.warmedPaths.clear();

            PlainActionFuture<ExternalSourceResolution> unboundedFut = new PlainActionFuture<>();
            queryResolver.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, false, unboundedFut);
            unboundedFut.get(10, TimeUnit.SECONDS);

            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/canon/f2.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
        }
    }

    public void testDiffOnListingDoesNotAdvanceSnapshotDuringActiveFullWarm() throws Exception {
        Settings settings = baseSettings(true).build();
        try (Fixture fixture = new Fixture(settings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsActive = dataset("ds_active", "src1", "s3://bucket/active/*.parquet", true);
            fixture.putFile("s3://bucket/active/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dsActive, src1);
            fixture.service.start();

            CountDownLatch inFullWarmMetadata = new CountDownLatch(1);
            CountDownLatch releaseFullWarmMetadata = new CountDownLatch(1);
            AtomicBoolean gateNextMetadata = new AtomicBoolean(true);
            fixture.reader.onMetadataHook = () -> {
                if (gateNextMetadata.compareAndSet(true, false)) {
                    inFullWarmMetadata.countDown();
                    try {
                        releaseFullWarmMetadata.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            };

            // Start full warm on ds_active; listObjects completes with {f1}, then Phase 1 metadata parks.
            fixture.service.onQueryUseDataset("ds_active", "parquet");
            assertTrue("full warm did not reach Phase 1 metadata", inFullWarmMetadata.await(10, TimeUnit.SECONDS));

            // While full warm is active, add f2 and run a live listing refresh.
            // Because full warm is active, onListingRefreshed must NOT advance snapshot to include f2.
            fixture.putFile("s3://bucket/active/f2.parquet", 2_000L, "v2");
            fixture.cacheService.clearAll();
            ExternalSourceResolver queryResolver = new ExternalSourceResolver(
                fixture.ioExecutor(),
                fixture.module,
                settings,
                fixture.cacheService,
                null,
                ExternalSourceResolver.DEFAULT_METADATA_READ_CONCURRENCY,
                null,
                null,
                null,
                null,
                null,
                fixture.listingService
            );
            ExternalSourceSpec spec = new ExternalSourceSpec(dsActive.resource(), DatasetRewriter.datasetConfig(src1, dsActive));
            CountDownLatch liveRefresh = new CountDownLatch(1);
            fixture.service.setOnListingRefreshHandledForTests(liveRefresh::countDown);
            PlainActionFuture<ExternalSourceResolution> liveFut = new PlainActionFuture<>();
            queryResolver.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, false, liveFut);
            liveFut.get(10, TimeUnit.SECONDS);
            assertTrue("live listing refresh during active warm did not finish", liveRefresh.await(10, TimeUnit.SECONDS));
            fixture.service.setOnListingRefreshHandledForTests(null);

            // Release full warm -> completes Phase 2 (warming f1).
            releaseFullWarmMetadata.countDown();
            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/active/f1.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
            fixture.reader.warmedPaths.clear();

            // Next live listing refresh must still detect f2 as newly added because the earlier live refresh
            // during active full warm did NOT advance the snapshot.
            fixture.cacheService.clearAll();
            PlainActionFuture<ExternalSourceResolution> liveFut2 = new PlainActionFuture<>();
            queryResolver.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, false, liveFut2);
            liveFut2.get(10, TimeUnit.SECONDS);
            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/active/f2.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
        }
    }

    public void testStrictRequestCapAndActualByteCapAndFillCeiling() throws Exception {
        // 1. Strict request cap: WARMING_MAX_REQUESTS = 2 with cached listing & schema -> at most 2 footer GETs admitted, never 3!
        Settings strictSettings = baseSettings(true).put(ExternalSourceCacheSettings.WARMING_MAX_REQUESTS.getKey(), 2).build();
        try (Fixture fixture = new Fixture(strictSettings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsCap = dataset("ds_strict_cap", "src1", "s3://bucket/strict/*.parquet", true);
            for (int i = 0; i < 6; i++) {
                fixture.putFile("s3://bucket/strict/f" + i + ".parquet", 1_000L + i, "v" + i);
            }
            fixture.setClusterMetadata(dsCap, src1);

            // Pre-populate listing & schema via a live resolve BEFORE starting warmer (with 0 footers warmed).
            ExternalSourceResolver preResolver = new ExternalSourceResolver(
                fixture.ioExecutor(),
                fixture.module,
                strictSettings,
                fixture.cacheService
            );
            preResolver.forceUnboundedListing(true);
            ExternalSourceSpec spec = new ExternalSourceSpec(dsCap.resource(), DatasetRewriter.datasetConfig(src1, dsCap));
            PlainActionFuture<ExternalSourceResolution> preFut = new PlainActionFuture<>();
            preResolver.resolve(List.of(spec), null, null, Set.of(), Set.of(), null, false, preFut);
            preFut.get(10, TimeUnit.SECONDS);

            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_strict_cap", "parquet");
            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET), greaterThan(0L));
            });
            assertThat("strict max_requests=2 must admit at most 2 footer GETs", fixture.reader.warmedPaths, hasSize(2));
            assertThat(fixture.accumulator().warmingRequests(), lessThanOrEqualTo(2L));
        }

        // 2. Independent actual-byte budget cap: WARMING_MAX_REQUESTS = 100, byte cap = 128B (each footer GET reads 64B).
        Settings byteCapSettings = baseSettings(true).put(ExternalSourceCacheSettings.WARMING_MAX_REQUESTS.getKey(), 100).build();
        try (Fixture fixture = new Fixture(byteCapSettings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsBytes = dataset("ds_bytes", "src1", "s3://bucket/bytes/*.parquet", true);
            for (int i = 0; i < 6; i++) {
                fixture.putFile("s3://bucket/bytes/f" + i + ".parquet", 1_000L + i, "v" + i);
            }
            fixture.setClusterMetadata(dsBytes, src1);

            ExternalSourceResolver preResolver = new ExternalSourceResolver(
                fixture.ioExecutor(),
                fixture.module,
                byteCapSettings,
                fixture.cacheService
            );
            preResolver.forceUnboundedListing(true);
            ExternalSourceSpec spec = new ExternalSourceSpec(dsBytes.resource(), DatasetRewriter.datasetConfig(src1, dsBytes));
            PlainActionFuture<ExternalSourceResolution> preFut = new PlainActionFuture<>();
            preResolver.resolve(List.of(spec), null, null, Set.of(), Set.of(), null, false, preFut);
            preFut.get(10, TimeUnit.SECONDS);

            fixture.service.setMaxWarmBytesForTests(128L);
            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_bytes", "parquet");

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET), greaterThan(0L));
            });
            assertThat("128B cap at 64B/footer must admit <= 2 footers", fixture.reader.warmedPaths.size(), lessThanOrEqualTo(2));
        }

        // 3. Cache fill ceiling (>= 50%) stops before starting warming.
        Settings fillSettings = baseSettings(true).build();
        try (Fixture fixture = new Fixture(fillSettings)) {
            fixture.reader.forcedFillRatio = 0.55;
            fixture.putFile("s3://bucket/full/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dataset("ds_full", "src1", "s3://bucket/full/*.parquet", true), dataSource("src1", "s3", true));
            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_full", "parquet");

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET), greaterThan(0L));
            });
            assertThat(fixture.reader.warmedPaths, hasSize(0));
        }

        // 4. ExternalByteCache.isUnderWritePressure() aborts warming even when heap fill ratios are 0.
        try (Fixture fixture = new Fixture(fillSettings, new ExternalByteCache() {
            @Override
            public byte[] get(FooterByteCache.Key key) {
                return null;
            }

            @Override
            public void put(FooterByteCache.Key key, byte[] bytes) {}

            @Override
            public boolean isUnderWritePressure() {
                return true;
            }
        })) {
            fixture.putFile("s3://bucket/pressured/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(
                dataset("ds_pressured", "src1", "s3://bucket/pressured/*.parquet", true),
                dataSource("src1", "s3", true)
            );
            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_pressured", "parquet");

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET), greaterThan(0L));
            });
            assertThat(fixture.reader.warmedPaths, hasSize(0));
        }
    }

    public void testShortTtlExclusionsAndElapsedHalfTtlStop() throws Exception {
        Settings shortListingTtl = baseSettings(true).put(ExternalSourceCacheSettings.LISTING_TTL.getKey(), "5s").build();
        try (Fixture fixture = new Fixture(shortListingTtl)) {
            fixture.putFile("s3://bucket/ttl/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dataset("ds_ttl", "src1", "s3://bucket/ttl/*.parquet", true), dataSource("src1", "s3", true));
            fixture.hintStore.recordDataset("ds_ttl", "parquet");
            fixture.service.start();
            fixture.setRecovered(true);

            assertBusy(() -> assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_TTL), equalTo(1L)));
            assertEquals(0, fixture.storage.listCalls.get());
        }

        // Elapsed >= TTL/2 mid-batch aborts remaining work with WARMING_ABORT_TTL.
        Settings batchTtl = baseSettings(true).put(ExternalSourceCacheSettings.LISTING_TTL.getKey(), "20s")
            .put(ExternalSourceCacheSettings.FOOTER_CACHE_TTL.getKey(), "20s")
            .build();
        try (Fixture fixture = new Fixture(batchTtl)) {
            fixture.putFile("s3://bucket/ttl1/f1.parquet", 1_000L, "v1");
            fixture.putFile("s3://bucket/ttl2/f2.parquet", 2_000L, "v2");
            ProjectMetadata.Builder pb = ProjectMetadata.builder(ProjectId.DEFAULT)
                .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("src1", dataSource("src1", "s3", true))))
                .putCustom(
                    DatasetMetadata.TYPE,
                    new DatasetMetadata(
                        Map.of(
                            "ds_ttl1",
                            dataset("ds_ttl1", "src1", "s3://bucket/ttl1/*.parquet", true),
                            "ds_ttl2",
                            dataset("ds_ttl2", "src1", "s3://bucket/ttl2/*.parquet", true)
                        )
                    )
                );
            ClusterState next = ClusterState.builder(fixture.clusterService.state())
                .metadata(Metadata.builder(fixture.clusterService.state().metadata()).put(pb.build()))
                .build();
            ClusterServiceUtils.setState(fixture.clusterService, next);
            fixture.hintStore.recordDataset("ds_ttl2", "parquet");
            fixture.clock.addAndGet(100L);
            fixture.hintStore.recordDataset("ds_ttl1", "parquet");

            AtomicInteger listCalls = new AtomicInteger();
            fixture.storage.onListHook = () -> {
                if (listCalls.incrementAndGet() == 1) {
                    // Advance clock past TTL/2 (10s) after target 1 starts listing.
                    fixture.clock.addAndGet(11_000L);
                }
            };
            fixture.service.start();
            fixture.setRecovered(true);

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_TTL), equalTo(1L));
            });
            assertEquals("target 2 must not be listed after TTL/2 elapsed", 1, fixture.storage.listCalls.get());
        }
    }

    public void testThreeConsecutiveIoErrorsStopBatch() throws Exception {
        Settings settings = baseSettings(true).build();
        try (Fixture fixture = new Fixture(settings)) {
            Map<String, Dataset> dsMap = new HashMap<>();
            for (int i = 1; i <= 4; i++) {
                String name = "ds_err" + i;
                dsMap.put(name, dataset(name, "src1", "s3://bucket/err" + i + "/*.parquet", true));
                fixture.putFile("s3://bucket/err" + i + "/f.parquet", 1_000L + i, "v" + i);
            }
            setMultipleDatasets(fixture, dsMap);
            for (int i = 4; i >= 1; i--) {
                fixture.clock.addAndGet(10L);
                fixture.hintStore.recordDataset("ds_err" + i, "parquet");
            }
            fixture.storage.listException = p -> new IOException("transient list failure for " + p);
            fixture.service.start();
            fixture.setRecovered(true);

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_ERROR), equalTo(3L));
            });
            assertEquals("4th target must never be listed after 3 consecutive errors", 3, fixture.storage.listCalls.get());
        }
    }

    public void testSingle503ThrottlingFailureStopsBatchImmediately() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceSettings.THROTTLE_MAX_RETRY_DURATION.getKey(), 1).build();
        try (Fixture fixture = new Fixture(settings)) {
            setMultipleDatasets(
                fixture,
                Map.of(
                    "ds_503_a",
                    dataset("ds_503_a", "src1", "s3://bucket/t503a/*.parquet", true),
                    "ds_503_b",
                    dataset("ds_503_b", "src1", "s3://bucket/t503b/*.parquet", true)
                )
            );
            fixture.putFile("s3://bucket/t503a/f.parquet", 1_000L, "v1");
            fixture.putFile("s3://bucket/t503b/f.parquet", 2_000L, "v2");
            fixture.hintStore.recordDataset("ds_503_b", "parquet");
            fixture.clock.addAndGet(10L);
            fixture.hintStore.recordDataset("ds_503_a", "parquet");

            fixture.storage.listException = p -> new ExternalUnavailableException(
                ExternalException.Condition.STORE_THROTTLED,
                p,
                "HTTP 503",
                "",
                true,
                2_000L
            );
            fixture.service.start();
            fixture.setRecovered(true);

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_ERROR), equalTo(1L));
            });
            assertEquals("2nd target must never be listed after a 503 throttle failure", 1, fixture.storage.listCalls.get());
        }
    }

    public void testBreakerTripStopsBatchImmediately() throws Exception {
        Settings settings = baseSettings(true).build();
        try (Fixture fixture = new Fixture(settings)) {
            setMultipleDatasets(
                fixture,
                Map.of(
                    "ds_cb1",
                    dataset("ds_cb1", "src1", "s3://bucket/cb1/*.parquet", true),
                    "ds_cb2",
                    dataset("ds_cb2", "src1", "s3://bucket/cb2/*.parquet", true)
                )
            );
            fixture.putFile("s3://bucket/cb1/f.parquet", 1_000L, "v1");
            fixture.putFile("s3://bucket/cb2/f.parquet", 2_000L, "v2");
            fixture.hintStore.recordDataset("ds_cb2", "parquet");
            fixture.clock.addAndGet(10L);
            fixture.hintStore.recordDataset("ds_cb1", "parquet");

            fixture.storage.listException = p -> new CircuitBreakingException(
                "breaker tripped",
                128L,
                64L,
                CircuitBreaker.Durability.TRANSIENT
            );
            fixture.service.start();
            fixture.setRecovered(true);

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BREAKER), equalTo(1L));
            });
            assertEquals("target 2 must never be listed after target 1 trips breaker", 1, fixture.storage.listCalls.get());
        }
    }

    public void testDynamicDisableAndCloseMidWarmActivelyAbortParkedIoWithoutManualRelease() throws Exception {
        Settings settings = baseSettings(true).build();
        try (Fixture fixture = new Fixture(settings)) {
            fixture.putFile("s3://bucket/cancel/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dataset("ds_cancel", "src1", "s3://bucket/cancel/*.parquet", true), dataSource("src1", "s3", true));
            CountDownLatch inListing = new CountDownLatch(1);
            CountDownLatch releaseListing = new CountDownLatch(1);
            fixture.storage.onListHook = () -> {
                try (Releasable ignored = StorageRetryCancellation.registerCancel(releaseListing::countDown)) {
                    inListing.countDown();
                    try {
                        assertTrue("cancel hook must release parked listing", releaseListing.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            };
            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_cancel", "parquet");
            assertTrue("warming did not enter listing", inListing.await(10, TimeUnit.SECONDS));

            // Do NOT manually release releaseListing — dynamic disable must sweep cancelHooks and release it!
            fixture.updateClusterSettings(Settings.builder().put(ExternalSourceCacheSettings.WARMING_ENABLED.getKey(), false).build());

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertEquals(0L, fixture.requestBreaker.getUsed());
            });
            assertEquals(1L, fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_DISABLED));

            CountDownLatch inListing2 = new CountDownLatch(1);
            CountDownLatch releaseListing2 = new CountDownLatch(1);
            fixture.storage.onListHook = () -> {
                try (Releasable ignored = StorageRetryCancellation.registerCancel(releaseListing2::countDown)) {
                    inListing2.countDown();
                    try {
                        assertTrue("dataset close cancel hook must release parked listing", releaseListing2.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            };
            fixture.clock.addAndGet(TimeValue.timeValueMinutes(5).millis() + 1_000L);
            fixture.updateClusterSettings(Settings.builder().put(ExternalSourceCacheSettings.WARMING_ENABLED.getKey(), true).build());
            fixture.service.onQueryUseDataset("ds_cancel", "parquet");
            assertTrue("second warming did not enter listing", inListing2.await(10, TimeUnit.SECONDS));

            // Do NOT manually release releaseListing2 — deleting dataset via clusterChanged must sweep cancelHooks!
            fixture.setClusterMetadata(null, dataSource("src1", "s3", true));

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertEquals(0L, fixture.requestBreaker.getUsed());
            });
            assertEquals(1L, fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_DATASET_CLOSED));
        }
    }

    public void testResolveTargetExceptionReleasesActiveTargetsAndCompletesDrain() throws Exception {
        Settings settings = baseSettings(true).build();
        try (Fixture fixture = new Fixture(settings)) {
            fixture.putFile("s3://bucket/ok/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dataset("ds_ok", "src1", "s3://bucket/ok/*.parquet", true), dataSource("src1", "s3", true));

            AtomicBoolean throwOnce = new AtomicBoolean(true);
            fixture.service.setResolveTargetHookForTests(targetId -> {
                if ("dataset:ds_throw".equals(targetId) && throwOnce.compareAndSet(true, false)) {
                    throw new IllegalStateException("injected cluster state failure during resolveTarget");
                }
            });
            fixture.hintStore.recordDataset("ds_ok", "parquet");
            fixture.clock.addAndGet(10L);
            fixture.hintStore.recordDataset("ds_throw", "parquet");
            fixture.service.start();
            fixture.setRecovered(true);

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertEquals(0L, fixture.requestBreaker.getUsed());
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/ok/f1.parquet"));
                assertEquals(1L, fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_ERROR));
            });
        }
    }

    /**
     * Fix 1 pin: releasing a {@link ConcurrencyLimiter} permit when a parked warm ticket's
     * cancellation predicate triggers (even re-entrantly invoking {@code wakeAsyncWaiters})
     * must not throw {@link java.util.ConcurrentModificationException}, must fail the warm ticket,
     * grant the next live ticket, and restore full permit count on live release.
     */
    public void testConcurrencyLimiterReleaseWithExpiredWarmTicketDoesNotThrowAndGrantsLiveTicket() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false));
        limiter.acquire();
        assertEquals(0, limiter.availablePermits());

        AtomicBoolean warmExpired = new AtomicBoolean(false);
        SubscribableListener<Void> warmTicket = limiter.acquireAsync(() -> {
            if (warmExpired.get()) {
                limiter.wakeAsyncWaiters();
                return true;
            }
            return false;
        }, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        SubscribableListener<Void> liveTicket = limiter.acquireAsync(() -> false, EsExecutors.DIRECT_EXECUTOR_SERVICE);

        PlainActionFuture<Void> warmResult = new PlainActionFuture<>();
        warmTicket.addListener(warmResult);
        PlainActionFuture<Void> liveResult = new PlainActionFuture<>();
        liveTicket.addListener(liveResult);

        warmExpired.set(true);
        limiter.release();

        ExecutionException warmFailure = expectThrows(ExecutionException.class, () -> warmResult.get(5, TimeUnit.SECONDS));
        assertThat(warmFailure.getCause(), instanceOf(TaskCancelledException.class));
        liveResult.get(5, TimeUnit.SECONDS);
        assertEquals(0, limiter.availablePermits());

        limiter.release();
        assertEquals(1, limiter.availablePermits());
    }

    /**
     * Fix 1 pin: the per-batch TTL/2 timer actively aborts a parked warm run without waiting for
     * another cancellation poll or manual clock advance.
     */
    public void testTtlHalfTimerCancelsParkedWarmWithoutWaitingForNextCheck() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceCacheSettings.LISTING_TTL.getKey(), "10s")
            .put(ExternalSourceCacheSettings.FOOTER_CACHE_TTL.getKey(), "10s")
            .build();
        try (Fixture fixture = new Fixture(settings)) {
            fixture.putFile("s3://bucket/ttlhalf/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(
                dataset("ds_ttlhalf", "src1", "s3://bucket/ttlhalf/*.parquet", true),
                dataSource("src1", "s3", true)
            );
            CountDownLatch inListing = new CountDownLatch(1);
            CountDownLatch releaseListing = new CountDownLatch(1);
            fixture.storage.onListHook = () -> {
                try (Releasable ignored = StorageRetryCancellation.registerCancel(releaseListing::countDown)) {
                    inListing.countDown();
                    try {
                        assertTrue("TTL/2 timer must cancel parked listing", releaseListing.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            };
            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_ttlhalf", "parquet");
            assertTrue("warming did not enter listing", inListing.await(10, TimeUnit.SECONDS));

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertEquals(0, fixture.service.inFlightWarmCountForTests());
                assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_TTL), equalTo(1L));
            });
        }
    }

    /**
     * Fix 3 pin: competing permit drainers and executor rejection during drain must both release
     * permits and settle every queued run without leaking {@code inFlightWarms} or {@code activeTargets}.
     */
    public void testWarmQueueCompetingDrainersAndExecutorRejectionLeaveZeroInFlight() throws Exception {
        Settings settings = baseSettings(true).build();
        // Part 1: 6 concurrent single-target warms with 2 permits; park first 2, release together.
        try (Fixture fixture = new Fixture(settings)) {
            Map<String, Dataset> dsMap = new HashMap<>();
            for (int i = 1; i <= 6; i++) {
                String name = "ds_q" + i;
                dsMap.put(name, dataset(name, "src1", "s3://bucket/q" + i + "/*.parquet", true));
                fixture.putFile("s3://bucket/q" + i + "/f.parquet", 1_000L + i, "v" + i);
            }
            setMultipleDatasets(fixture, dsMap);

            CountDownLatch twoInFlight = new CountDownLatch(2);
            CountDownLatch releaseTwo = new CountDownLatch(1);
            AtomicInteger hookCalls = new AtomicInteger();
            fixture.storage.onListHook = () -> {
                if (hookCalls.incrementAndGet() <= 2) {
                    twoInFlight.countDown();
                    try {
                        releaseTwo.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            };

            fixture.service.start();
            for (int i = 1; i <= 6; i++) {
                fixture.service.onQueryUseDataset("ds_q" + i, "parquet");
            }
            assertTrue("first 2 warms did not park", twoInFlight.await(10, TimeUnit.SECONDS));
            assertEquals(2, fixture.service.inFlightWarmCountForTests());

            releaseTwo.countDown();
            assertBusy(() -> {
                assertEquals(0, fixture.service.inFlightWarmCountForTests());
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.reader.warmedPaths, hasSize(6));
            });
        }

        // Part 2: reject queued dispatch from drainPendingWarms -> permit & active target still settle to 0.
        AtomicBoolean rejectQueuedDispatches = new AtomicBoolean(false);
        AtomicInteger injectedRejections = new AtomicInteger();
        try (Fixture fixture = new Fixture(settings, delegate -> new ExecutorService() {
            @Override
            public void shutdown() {
                delegate.shutdown();
            }

            @Override
            public List<Runnable> shutdownNow() {
                return delegate.shutdownNow();
            }

            @Override
            public boolean isShutdown() {
                return delegate.isShutdown();
            }

            @Override
            public boolean isTerminated() {
                return delegate.isTerminated();
            }

            @Override
            public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
                return delegate.awaitTermination(timeout, unit);
            }

            @Override
            public <T> Future<T> submit(Callable<T> task) {
                return delegate.submit(task);
            }

            @Override
            public <T> Future<T> submit(Runnable task, T result) {
                return delegate.submit(task, result);
            }

            @Override
            public Future<?> submit(Runnable task) {
                return delegate.submit(task);
            }

            @Override
            public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks) throws InterruptedException {
                return delegate.invokeAll(tasks);
            }

            @Override
            public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit)
                throws InterruptedException {
                return delegate.invokeAll(tasks, timeout, unit);
            }

            @Override
            public <T> T invokeAny(Collection<? extends Callable<T>> tasks) throws InterruptedException, ExecutionException {
                return delegate.invokeAny(tasks);
            }

            @Override
            public <T> T invokeAny(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit) throws InterruptedException,
                ExecutionException, TimeoutException {
                return delegate.invokeAny(tasks, timeout, unit);
            }

            @Override
            public void execute(Runnable command) {
                if (rejectQueuedDispatches.get()) {
                    injectedRejections.incrementAndGet();
                    throw new EsRejectedExecutionException("injected queue rejection");
                }
                delegate.execute(command);
            }
        })) {
            Map<String, Dataset> dsMap = new HashMap<>();
            for (int i = 1; i <= 4; i++) {
                String name = "ds_rej" + i;
                dsMap.put(name, dataset(name, "src1", "s3://bucket/rej" + i + "/*.parquet", true));
                fixture.putFile("s3://bucket/rej" + i + "/f.parquet", 1_000L + i, "v" + i);
            }
            setMultipleDatasets(fixture, dsMap);

            CountDownLatch twoInFlight = new CountDownLatch(2);
            CountDownLatch releaseTwo = new CountDownLatch(1);
            AtomicInteger hookCalls = new AtomicInteger();
            fixture.reader.onFooterLoadHook = () -> {
                if (hookCalls.incrementAndGet() <= 2) {
                    twoInFlight.countDown();
                    try {
                        releaseTwo.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            };

            fixture.service.start();
            for (int i = 1; i <= 4; i++) {
                fixture.service.onQueryUseDataset("ds_rej" + i, "parquet");
            }
            assertTrue("first 2 warms did not park", twoInFlight.await(10, TimeUnit.SECONDS));
            assertBusy(() -> assertEquals(2, fixture.service.pendingWarmStartCountForTests()));

            rejectQueuedDispatches.set(true);
            releaseTwo.countDown();

            assertBusy(() -> {
                assertEquals(0, fixture.service.inFlightWarmCountForTests());
                assertEquals(0, fixture.service.activeWarmCount());
                assertEquals(0, fixture.service.pendingWarmStartCountForTests());
            });
            assertThat("queued drain dispatches must hit injected executor rejection", injectedRejections.get(), greaterThan(0));
            assertThat(fixture.reader.warmedPaths, hasSize(2));
        }
    }

    /**
     * Fix 4 pins: pre-dispatch storage budgeting rejects (a) 2nd footer GET when 1 request remains,
     * (b) 64 KiB read when 1 KiB remains, and (c) fails 503 {@code STORE_THROTTLED} on attempt 1
     * without retrying even when throttle retry duration is large.
     */
    public void testPreDispatchBudgetRejectsSecondGetOversizedTailAndNoThrottleRetry() throws Exception {
        // (a) 2-GET footer reader with max_requests = 1 -> 2nd GET rejected before dispatch.
        Settings oneReqSettings = baseSettings(true).put(ExternalSourceCacheSettings.WARMING_MAX_REQUESTS.getKey(), 1).build();
        try (Fixture fixture = new Fixture(oneReqSettings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsTwoGet = dataset("ds_twoget", "src1", "s3://bucket/twoget/*.parquet", true);
            fixture.putFile("s3://bucket/twoget/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dsTwoGet, src1);

            ExternalSourceResolver preResolver = new ExternalSourceResolver(
                fixture.ioExecutor(),
                fixture.module,
                oneReqSettings,
                fixture.cacheService
            );
            preResolver.forceUnboundedListing(true);
            ExternalSourceSpec spec = new ExternalSourceSpec(dsTwoGet.resource(), DatasetRewriter.datasetConfig(src1, dsTwoGet));
            PlainActionFuture<ExternalSourceResolution> preFut = new PlainActionFuture<>();
            preResolver.resolve(List.of(spec), null, null, Set.of(), Set.of(), null, false, preFut);
            preFut.get(10, TimeUnit.SECONDS);
            fixture.storage.readCalls.set(0);

            fixture.reader.twoGetFooter = true;
            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_twoget", "parquet");

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET), greaterThan(0L));
            });
            assertEquals("2nd footer GET must be rejected pre-dispatch", 1, fixture.storage.readCalls.get());
            assertThat(fixture.reader.warmedPaths, hasSize(0));
        }

        // (b) 64 KiB read with 1 KiB byte budget -> 0 reads dispatched.
        Settings byteSettings = baseSettings(true).put(ExternalSourceCacheSettings.WARMING_MAX_REQUESTS.getKey(), 10).build();
        try (Fixture fixture = new Fixture(byteSettings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsTail = dataset("ds_tail", "src1", "s3://bucket/tail/*.parquet", true);
            fixture.putFile("s3://bucket/tail/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dsTail, src1);

            ExternalSourceResolver preResolver = new ExternalSourceResolver(
                fixture.ioExecutor(),
                fixture.module,
                byteSettings,
                fixture.cacheService
            );
            preResolver.forceUnboundedListing(true);
            ExternalSourceSpec spec = new ExternalSourceSpec(dsTail.resource(), DatasetRewriter.datasetConfig(src1, dsTail));
            PlainActionFuture<ExternalSourceResolution> preFut = new PlainActionFuture<>();
            preResolver.resolve(List.of(spec), null, null, Set.of(), Set.of(), null, false, preFut);
            preFut.get(10, TimeUnit.SECONDS);
            fixture.storage.readCalls.set(0);

            fixture.reader.footerReadBytes = 64 * 1024;
            fixture.service.setMaxWarmBytesForTests(1024L);
            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_tail", "parquet");

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET), greaterThan(0L));
            });
            assertEquals("64 KiB read must be rejected pre-dispatch under 1 KiB budget", 0, fixture.storage.readCalls.get());
            assertThat(fixture.reader.warmedPaths, hasSize(0));
        }

        // (c) 503 STORE_THROTTLED during footer read fails on attempt 1 without retrying even under 30s throttle retry budget.
        Settings throttleSettings = baseSettings(true).put(ExternalSourceSettings.THROTTLE_MAX_RETRY_DURATION.getKey(), 30).build();
        try (Fixture fixture = new Fixture(throttleSettings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset ds503 = dataset("ds_503_obj", "src1", "s3://bucket/obj503/*.parquet", true);
            fixture.putFile("s3://bucket/obj503/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(ds503, src1);

            ExternalSourceResolver preResolver = new ExternalSourceResolver(
                fixture.ioExecutor(),
                fixture.module,
                throttleSettings,
                fixture.cacheService
            );
            preResolver.forceUnboundedListing(true);
            ExternalSourceSpec spec = new ExternalSourceSpec(ds503.resource(), DatasetRewriter.datasetConfig(src1, ds503));
            PlainActionFuture<ExternalSourceResolution> preFut = new PlainActionFuture<>();
            preResolver.resolve(List.of(spec), null, null, Set.of(), Set.of(), null, false, preFut);
            preFut.get(10, TimeUnit.SECONDS);
            fixture.storage.readCalls.set(0);

            fixture.storage.readException = p -> new ExternalUnavailableException(
                ExternalException.Condition.STORE_THROTTLED,
                p,
                "HTTP 503",
                "",
                true,
                10L
            );
            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_503_obj", "parquet");

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_ERROR), equalTo(1L));
            });
            assertEquals("warming read must fail on attempt 1 without throttle retry", 1, fixture.storage.readCalls.get());
        }
    }

    /**
     * Fix 5 pin: an {@link AssertionError} during async Phase-2 split discovery on a WITH-config dataset
     * closes the {@code StorageProviderCache} lease, releases breaker and active warm state, and increments
     * {@code WARMING_ABORT_ERROR}.
     */
    public void testAsyncPhase2AssertionErrorClosesWithProviderLeaseAndReleasesResources() throws Exception {
        Settings settings = baseSettings(true).build();
        try (Fixture fixture = new Fixture(settings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsErr = dataset("ds_phase2_err", "src1", "s3://bucket/p2err/*.parquet", true);
            fixture.putFile("s3://bucket/p2err/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dsErr, src1);

            // Part 1: wrapped Error delivered asynchronously from reader callback (as ParquetFormatReader does).
            fixture.reader.discoverSplitRangesAsyncHook = obj -> { throw new AssertionError("injected async Phase-2 AssertionError"); };
            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_phase2_err", "parquet");

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertEquals(0, fixture.service.inFlightWarmCountForTests());
                assertEquals(0L, fixture.requestBreaker.getUsed());
                assertEquals(0, fixture.module.storageProviderRegistry().leasedProviderCountForTests());
                assertEquals(1L, fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_ERROR));
            });

            // Part 2: synchronous AssertionError thrown out of discoverSplitRangesAsync directly through FileSplitProvider.
            FileSplitProvider directSplits = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                fixture.module.codecRegistry(),
                fixture.module.storageProviderRegistry(),
                fixture.module.formatReaderRegistry(),
                settings,
                fixture.ioExecutor(),
                fixture.listingService,
                null,
                fixture.bf
            );
            ExternalSourceResolver resolver = new ExternalSourceResolver(
                fixture.ioExecutor(),
                fixture.module,
                settings,
                fixture.cacheService
            );
            ExternalSourceSpec spec = new ExternalSourceSpec(dsErr.resource(), DatasetRewriter.datasetConfig(src1, dsErr));
            PlainActionFuture<ExternalSourceResolution> resFut = new PlainActionFuture<>();
            resolver.resolve(List.of(spec), null, null, Set.of(), Set.of(), null, false, resFut);
            ExternalSourceResolution.ResolvedSource resolved = resFut.get(10, TimeUnit.SECONDS).resolvedSource(spec);
            assertEquals(0, fixture.module.storageProviderRegistry().leasedProviderCountForTests());

            fixture.reader.syncThrowInDiscoverAsync = new AssertionError("injected synchronous Phase-2 AssertionError");
            PlainActionFuture<SplitDiscoveryResult> splitFut = new PlainActionFuture<>();
            AssertionError thrown = expectThrows(
                AssertionError.class,
                () -> directSplits.discoverSplitsAsync(
                    new SplitDiscoveryContext(
                        resolved.metadata(),
                        resolved.fileList(),
                        Map.of(),
                        DatasetRewriter.datasetConfig(src1, dsErr),
                        null,
                        List.of(),
                        ExternalSchema.EMPTY
                    ),
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    splitFut
                )
            );
            assertThat(thrown.getMessage(), equalTo("injected synchronous Phase-2 AssertionError"));
            assertTrue("outer listener must be settled before Error escapes", splitFut.isDone());
            assertEquals(0, fixture.module.storageProviderRegistry().leasedProviderCountForTests());
        }
    }

    /**
     * Fix 6 pin: when 4,097 files share an identical {@code mtime}, unchanged re-listing warms 0 files
     * and rewriting the boundary file {@code f0001} warms only {@code f0001}.
     */
    public void testDiffOnListingBoundaryTieBreakTiedMtime4097Files() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 10_000)
            .put(ExternalSourceSettings.MAX_LISTED_OBJECTS.getKey(), 10_000)
            .put(ExternalSourceCacheSettings.CACHE_SIZE.getKey(), "64mb")
            .build();
        try (Fixture fixture = new Fixture(settings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsTie = dataset("ds_tie", "src1", "s3://bucket/tie/*.parquet", true);
            for (int i = 0; i < 4097; i++) {
                String path = String.format(Locale.ROOT, "s3://bucket/tie/f%04d.parquet", i);
                fixture.putFile(path, 1_000L, "v" + i);
            }
            fixture.setClusterMetadata(dsTie, src1);
            fixture.service.start();
            fixture.hintStore.recordDataset("ds_tie", "parquet");

            ExternalSourceResolver queryResolver = new ExternalSourceResolver(
                fixture.ioExecutor(),
                fixture.module,
                settings,
                fixture.cacheService,
                null,
                ExternalSourceResolver.DEFAULT_METADATA_READ_CONCURRENCY,
                null,
                null,
                null,
                null,
                null,
                fixture.listingService
            );
            ExternalSourceSpec spec = new ExternalSourceSpec(dsTie.resource(), DatasetRewriter.datasetConfig(src1, dsTie));

            CountDownLatch refresh1 = new CountDownLatch(1);
            fixture.service.setOnListingRefreshHandledForTests(refresh1::countDown);
            PlainActionFuture<ExternalSourceResolution> fut1 = new PlainActionFuture<>();
            queryResolver.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, false, fut1);
            fut1.get(10, TimeUnit.SECONDS);
            assertTrue("initial listing refresh did not finish", refresh1.await(10, TimeUnit.SECONDS));

            // Re-list exact same 4,097 files with tied mtime=1_000L -> 0 files warm.
            fixture.cacheService.setEnabled(false);
            fixture.cacheService.setEnabled(true);
            fixture.reader.warmedPaths.clear();
            CountDownLatch refresh2 = new CountDownLatch(1);
            fixture.service.setOnListingRefreshHandledForTests(refresh2::countDown);
            PlainActionFuture<ExternalSourceResolution> fut2 = new PlainActionFuture<>();
            queryResolver.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, false, fut2);
            fut2.get(10, TimeUnit.SECONDS);
            assertTrue("re-list refresh did not finish", refresh2.await(10, TimeUnit.SECONDS));
            fixture.service.setOnListingRefreshHandledForTests(null);
            assertBusy(() -> assertEquals(0, fixture.service.activeWarmCount()));
            assertThat("unchanged tied-mtime 4097-file re-list must warm 0 files", fixture.reader.warmedPaths, hasSize(0));

            // Rewrite boundary file f0001 with new version at same tied mtime=1_000L -> only f0001 warms.
            fixture.putFile("s3://bucket/tie/f0001.parquet", 1_000L, "v1-updated");
            fixture.cacheService.setEnabled(false);
            fixture.cacheService.setEnabled(true);
            PlainActionFuture<ExternalSourceResolution> fut3 = new PlainActionFuture<>();
            queryResolver.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, false, fut3);
            fut3.get(10, TimeUnit.SECONDS);
            assertBusy(() -> {
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/tie/f0001.parquet"));
                assertEquals(0, fixture.service.activeWarmCount());
            });
        }
    }

    /**
     * Sol R3 #3 pins: Phase-1 LIST, directory probe, and {@code exists()} honor the per-attempt
     * request budget and fail 503 {@code STORE_THROTTLED} on attempt 1 without retrying even when
     * {@code THROTTLE_MAX_RETRY_DURATION} is large.
     */
    public void testPhase1ListAndExistsBudgetGateAndNoThrottleRetry() throws Exception {
        // (a) Cold LIST hitting 503 STORE_THROTTLED fails on attempt 1 without throttle retry.
        Settings throttleSettings = baseSettings(true).put(ExternalSourceSettings.THROTTLE_MAX_RETRY_DURATION.getKey(), 30).build();
        try (Fixture fixture = new Fixture(throttleSettings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsList503 = dataset("ds_list_503", "src1", "s3://bucket/list503/*.parquet", true);
            fixture.putFile("s3://bucket/list503/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dsList503, src1);
            fixture.storage.listException = p -> new ExternalUnavailableException(
                ExternalException.Condition.STORE_THROTTLED,
                p,
                "HTTP 503",
                "",
                true,
                10L
            );
            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_list_503", "parquet");

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertEquals(0, fixture.service.inFlightWarmCountForTests());
                assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_ERROR), equalTo(1L));
            });
            assertEquals("cold warming LIST must fail on attempt 1 without throttle retry", 1, fixture.storage.listCalls.get());
        }

        // (b) Concrete brace-enumerated exists() hitting 503 STORE_THROTTLED fails on attempt 1 without throttle retry.
        try (Fixture fixture = new Fixture(throttleSettings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsExists503 = dataset("ds_exists_503", "src1", "s3://bucket/ex{1,2}.parquet", true);
            fixture.putFile("s3://bucket/ex1.parquet", 1_000L, "v1");
            fixture.putFile("s3://bucket/ex2.parquet", 1_000L, "v2");
            fixture.setClusterMetadata(dsExists503, src1);
            fixture.storage.existsException = p -> new ExternalUnavailableException(
                ExternalException.Condition.STORE_THROTTLED,
                p,
                "HTTP 503",
                "",
                true,
                10L
            );
            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_exists_503", "parquet");

            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertEquals(0, fixture.service.inFlightWarmCountForTests());
                assertThat(fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_ERROR), equalTo(1L));
            });
            assertEquals("cold warming exists() must fail on attempt 1 without throttle retry", 1, fixture.storage.existsCalls.get());
        }

        // (c) Concurrent listObjects with 1 remaining request admits at most 1 attempt; 2nd is rejected pre-dispatch.
        Settings oneReqSettings = baseSettings(true).put(ExternalSourceCacheSettings.WARMING_MAX_REQUESTS.getKey(), 1).build();
        try (Fixture fixture = new Fixture(oneReqSettings)) {
            fixture.service.start();
            fixture.putFile("s3://bucket/conc/f1.parquet", 1_000L, "v1");
            AtomicInteger remainingRequests = new AtomicInteger(1);
            FileSplitProvider.WarmingGate oneReqGate = new FileSplitProvider.WarmingGate() {
                @Override
                public int maxFooterConcurrency(int defaultConcurrency) {
                    return defaultConcurrency;
                }

                @Override
                public IoReservation tryReserveIo(int requestedRequests, long requestedBytes) {
                    while (true) {
                        int prev = remainingRequests.get();
                        if (prev < requestedRequests) {
                            return null;
                        }
                        if (remainingRequests.compareAndSet(prev, prev - requestedRequests)) {
                            AtomicBoolean settled = new AtomicBoolean();
                            return (actualBytes, actualRequests) -> {
                                if (settled.compareAndSet(false, true)) {
                                    long unused = Math.max(0L, requestedRequests - actualRequests);
                                    if (unused > 0L) {
                                        remainingRequests.addAndGet((int) unused);
                                    }
                                }
                            };
                        }
                    }
                }

                @Override
                public void recordUnreservedIo(long actualBytes, long actualRequests) {}

                @Override
                public void onThrottled() {}
            };

            StorageProvider raw = fixture.module.storageProviderRegistry()
                .createProviderTrackingConsumedKeys("s3", oneReqSettings, Map.of("endpoint", "http://127.0.0.1:9999"))
                .value();
            StorageProvider budgeted = BudgetedStorageProvider.wrap(raw, oneReqGate);
            CountDownLatch firstInList = new CountDownLatch(1);
            CountDownLatch releaseFirst = new CountDownLatch(1);
            fixture.storage.onListHook = () -> {
                firstInList.countDown();
                try {
                    assertTrue(releaseFirst.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            };

            PlainActionFuture<Void> firstFut = new PlainActionFuture<>();
            fixture.ioExecutor().execute(() -> {
                try (StorageIterator it = budgeted.listObjects(StoragePath.of("s3://bucket/conc"), true)) {
                    assertTrue(it.hasNext());
                    firstFut.onResponse(null);
                } catch (Exception e) {
                    firstFut.onFailure(e);
                }
            });
            assertTrue("first listObjects did not enter storage", firstInList.await(10, TimeUnit.SECONDS));

            // Concurrent 2nd listObjects and BudgetedStorageObject.exists() must be rejected pre-dispatch.
            expectThrows(TaskCancelledException.class, () -> budgeted.listObjects(StoragePath.of("s3://bucket/conc"), true));
            expectThrows(TaskCancelledException.class, () -> budgeted.newObject(StoragePath.of("s3://bucket/conc/f1.parquet")).exists());
            assertEquals(1, fixture.storage.listCalls.get());
            assertEquals(0, fixture.storage.existsCalls.get());

            releaseFirst.countDown();
            firstFut.get(10, TimeUnit.SECONDS);
            StorageProviderCache.closeLease(budgeted);
            assertEquals(0, fixture.module.storageProviderRegistry().leasedProviderCountForTests());
        }
    }

    /**
     * Sol R3 #4 pin: when a sibling request exhausts the warm byte budget and trips {@code budget.stop()},
     * the per-batch TTL/2 watchdog timer remains armed and still cancels an earlier parked async GET.
     */
    public void testTtlHalfWatchdogRemainsArmedAfterSiblingBudgetStop() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceCacheSettings.LISTING_TTL.getKey(), "10s")
            .put(ExternalSourceCacheSettings.FOOTER_CACHE_TTL.getKey(), "10s")
            .put(ExternalSourceCacheSettings.WARMING_MAX_REQUESTS.getKey(), 10)
            .build();
        try (Fixture fixture = new Fixture(settings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsWatchdog = dataset("ds_ttl_drain", "src1", "s3://bucket/ttldrain/*.parquet", true);
            fixture.putFile("s3://bucket/ttldrain/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dsWatchdog, src1);

            AtomicBoolean get1Started = new AtomicBoolean();
            AtomicBoolean get1Cancelled = new AtomicBoolean();
            AtomicBoolean get2DeniedPreDispatch = new AtomicBoolean();

            fixture.storage.startReadBytesAsyncHook = (path, pos, len, factory, exec, listener) -> {
                if (len == 64L) {
                    get1Started.set(true);
                    AtomicBoolean settled = new AtomicBoolean();
                    // Park GET #1 indefinitely until the TTL/2 watchdog aborts it; never manually release.
                    return () -> {
                        if (settled.compareAndSet(false, true)) {
                            get1Cancelled.set(true);
                            listener.onFailure(new TaskCancelledException("cancelled parked async GET #1"));
                        }
                    };
                }
                return null;
            };
            fixture.reader.customDiscoverSplitRangesAsync = (obj, exec, listener) -> {
                DirectBufferFactory factory = DirectBufferFactory.forBreaker(fixture.requestBreaker);
                obj.startReadBytesAsync(0L, 64L, factory, exec, ActionListener.wrap(buf -> {
                    buf.close();
                    listener.onResponse(List.of());
                }, listener::onFailure));
                // Sibling 64 KiB GET exceeds maxWarmBytesForTests (1024 B) -> trips budget.stop().
                obj.startReadBytesAsync(
                    0L,
                    64L * 1024L,
                    factory,
                    exec,
                    ActionListener.wrap(DirectReadBuffer::close, e -> get2DeniedPreDispatch.set(e instanceof TaskCancelledException))
                );
            };

            fixture.service.setMaxWarmBytesForTests(1024L);
            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_ttl_drain", "parquet");

            assertBusy(() -> {
                assertTrue("GET #1 did not park", get1Started.get());
                assertTrue("sibling GET #2 must be denied pre-dispatch", get2DeniedPreDispatch.get());
            });

            // Wait for TTL/2 (~5s) watchdog to cancel parked GET #1 and drain cleanly.
            assertBusy(() -> {
                assertTrue("TTL/2 watchdog must still cancel parked GET #1 after budget.stop()", get1Cancelled.get());
                assertEquals(0, fixture.service.activeWarmCount());
                assertEquals(0, fixture.service.inFlightWarmCountForTests());
                assertEquals(0L, fixture.requestBreaker.getUsed());
                assertEquals(1L, fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET));
            });
        }
    }

    /**
     * Sol R3 #5 pin: a fatal {@link AssertionError} thrown synchronously after a delayed concurrency permit
     * grant in {@code ConcurrencyLimitedStorageObject.startReadBytesAsync} releases the permit, settles the
     * Phase-2 gather, closes the WITH-config {@code StorageProviderCache} lease, and leaves zero leaks.
     */
    public void testDelayedPermitGrantStartAssertionErrorReleasesPermitAndLease() throws Exception {
        Settings settings = baseSettings(true).put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 1).build();
        try (Fixture fixture = new Fixture(settings)) {
            DataSource src1 = dataSource("src1", "s3", true);
            Dataset dsErr = dataset("ds_delayed_err", "src1", "s3://bucket/delayed/*.parquet", true);
            fixture.putFile("s3://bucket/delayed/f1.parquet", 1_000L, "v1");
            fixture.setClusterMetadata(dsErr, src1);

            ConcurrencyLimiter limiter = fixture.module.storageProviderRegistry().limiterForScheme("s3");
            CountDownLatch parkedInLimiter = new CountDownLatch(1);
            fixture.storage.startReadBytesAsyncHook = (path, pos, len, factory, exec, listener) -> {
                throw new AssertionError("injected startReadBytesAsync AssertionError");
            };
            fixture.reader.customDiscoverSplitRangesAsync = (obj, exec, listener) -> {
                assertTrue("must acquire sole s3 permit before queueing async read", limiter.tryAcquire());
                DirectBufferFactory factory = DirectBufferFactory.forBreaker(fixture.requestBreaker);
                obj.startReadBytesAsync(0L, 64L, factory, exec, ActionListener.wrap(buf -> {
                    buf.close();
                    listener.onResponse(List.of());
                }, listener::onFailure));
                parkedInLimiter.countDown();
            };

            fixture.service.start();
            fixture.service.onQueryUseDataset("ds_delayed_err", "parquet");

            assertTrue("async read did not park in ConcurrencyLimiter", parkedInLimiter.await(10, TimeUnit.SECONDS));
            assertEquals(0, limiter.availablePermits());
            assertEquals(1, limiter.asyncWaiterCount());

            Thread.UncaughtExceptionHandler originalHandler = Thread.getDefaultUncaughtExceptionHandler();
            CountDownLatch rethrowLatch = new CountDownLatch(1);
            AtomicReference<Throwable> rethrown = new AtomicReference<>();
            Thread.setDefaultUncaughtExceptionHandler((thread, throwable) -> {
                if ("elasticsearch-error-rethrower".equals(thread.getName())) {
                    rethrown.set(throwable);
                    rethrowLatch.countDown();
                    return;
                }
                if (originalHandler != null) {
                    originalHandler.uncaughtException(thread, throwable);
                }
            });
            try {
                limiter.release();
                assertTrue("fatal AssertionError was not rethrown to uncaught handler", rethrowLatch.await(10, TimeUnit.SECONDS));
                assertThat(rethrown.get(), instanceOf(AssertionError.class));
                assertThat(rethrown.get().getMessage(), equalTo("injected startReadBytesAsync AssertionError"));
            } finally {
                Thread.setDefaultUncaughtExceptionHandler(originalHandler);
            }

            assertBusy(() -> {
                assertEquals("delayed-grant permit must be released on Error", 1, limiter.availablePermits());
                assertEquals(0, limiter.asyncWaiterCount());
                assertEquals(0, fixture.module.storageProviderRegistry().leasedProviderCountForTests());
                assertEquals(0, fixture.service.activeWarmCount());
                assertEquals(0, fixture.service.inFlightWarmCountForTests());
                assertEquals(0L, fixture.requestBreaker.getUsed());
                assertEquals(1L, fixture.accumulator().warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_ERROR));
            });
        }
    }

    /**
     * Sol R3 #7 pins: across listing, schema, footer-byte, and parsed-footer caches, replacements of an
     * existing live entry and oversized self-evictions do not fire {@link CacheInsertionObserver}.
     */
    public void testWarmCacheInsertionObserverSkipsReplacementsAndOversizedSelfEvictions() throws Exception {
        Settings settings = Settings.builder()
            .put(ExternalSourceCacheSettings.CACHE_ENABLED.getKey(), true)
            .put(ExternalSourceCacheSettings.CACHE_SIZE.getKey(), "16kb")
            .put(ExternalSourceCacheSettings.FOOTER_CACHE_SIZE.getKey(), "1kb")
            .put(ExternalSourceCacheSettings.FOOTER_PARSED_CACHE_SIZE.getKey(), "1kb")
            .put(ExternalSourceCacheSettings.LISTING_TTL.getKey(), "5m")
            .put(ExternalSourceCacheSettings.FOOTER_CACHE_TTL.getKey(), "5m")
            .build();

        AtomicInteger listings = new AtomicInteger();
        AtomicInteger schemas = new AtomicInteger();
        AtomicInteger footerBytes = new AtomicInteger();
        AtomicInteger parsedFooters = new AtomicInteger();
        CacheInsertionObserver observer = new CacheInsertionObserver() {
            @Override
            public void onListingInserted() {
                listings.incrementAndGet();
            }

            @Override
            public void onSchemaInserted() {
                schemas.incrementAndGet();
            }

            @Override
            public void onFooterBytesInserted() {
                footerBytes.incrementAndGet();
            }

            @Override
            public void onParsedFooterInserted() {
                parsedFooters.incrementAndGet();
            }
        };

        try (
            ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings);
            Releasable ignored = CacheInsertionObserver.activate(observer)
        ) {
            // 1. Listing cache (InFlightCache + Cache#putWithResult): absent -> 1; duplicate/replacement -> 1; oversized -> 1.
            ListingCacheKey lKey1 = ListingCacheKey.build("s3", "bucket", "/a/*.parquet", "", "", Map.of(), "");
            ListingCacheKey lKeyHuge = ListingCacheKey.build("s3", "bucket", "/huge/*.parquet", "", "", Map.of(), "");
            FileList smallList = GlobExpander.fileListOf(
                List.of(new StorageEntry(StoragePath.of("s3://bucket/a/f1.parquet"), 128L, Instant.EPOCH, "v1")),
                "s3://bucket/a/*.parquet"
            );
            long gen1 = cacheService.captureListingGeneration(lKey1);
            cacheService.publishListingIfAbsent(lKey1, smallList, gen1);
            assertEquals(1, listings.get());
            long gen2 = cacheService.captureListingGeneration(lKey1);
            cacheService.publishListingIfAbsent(lKey1, smallList, gen2);
            assertEquals("duplicate/existing listing must not increment observer", 1, listings.get());

            List<StorageEntry> manyEntries = new ArrayList<>();
            for (int i = 0; i < 120; i++) {
                manyEntries.add(new StorageEntry(StoragePath.of("s3://bucket/huge/file_" + i + ".parquet"), 128L, Instant.EPOCH, "v" + i));
            }
            FileList hugeList = GlobExpander.fileListOf(manyEntries, "s3://bucket/huge/*.parquet");
            cacheService.getOrComputeListing(lKeyHuge, k -> hugeList);
            assertEquals("oversized self-evicted listing must not increment observer", 1, listings.get());

            // 2. Schema cache: absent -> 1; replacement -> 1; oversized -> 1.
            DatasetIdentity identity = DatasetIdentity.of("v1", "", "s3://bucket", "parquet", "parquet");
            SchemaCacheKey sKey1 = new SchemaCacheKey(identity, "s3://bucket/a/f1.parquet", 1_000L, SchemaCacheKey.INFERRED, "v1");
            SchemaCacheKey sKeyHuge = new SchemaCacheKey(identity, "s3://bucket/a/huge.parquet", 1_000L, SchemaCacheKey.INFERRED, "v1");
            SchemaCacheEntry smallSchema = new SchemaCacheEntry(
                List.of(datasetColumn("id", DataType.LONG, true)),
                "parquet",
                "s3://bucket/a/f1.parquet",
                Map.of(),
                Map.of(),
                List.of(),
                List.of()
            );
            SchemaCacheEntry replacementSchema = new SchemaCacheEntry(
                List.of(datasetColumn("id", DataType.LONG, true), datasetColumn("name", DataType.KEYWORD, true)),
                "parquet",
                "s3://bucket/a/f1.parquet",
                Map.of(),
                Map.of(),
                List.of(),
                List.of()
            );
            List<DatasetField> manyCols = new ArrayList<>();
            for (int i = 0; i < 64; i++) {
                manyCols.add(datasetColumn("col_" + i + "_extra_padding_for_weight", DataType.KEYWORD, true));
            }
            SchemaCacheEntry hugeSchema = new SchemaCacheEntry(
                manyCols,
                "parquet",
                "s3://bucket/a/huge.parquet",
                Map.of(),
                Map.of(),
                List.of(),
                List.of()
            );
            cacheService.putSchema(sKey1, smallSchema);
            assertEquals(1, schemas.get());
            cacheService.putSchema(sKey1, replacementSchema);
            assertEquals("replacement of live schema entry must not increment observer", 1, schemas.get());
            cacheService.putSchema(sKeyHuge, hugeSchema);
            assertEquals("oversized schema entry must not increment observer", 1, schemas.get());

            // 3. FooterByteCache: absent -> 1; replacement -> 1; oversized -> 1.
            FooterByteCache fb = FooterByteCache.fromSettings(settings);
            FooterByteCache.Key fk1 = new FooterByteCache.Key(STUB_IDENTITY, "s3://bucket/a/f1.parquet", 128L, "v1");
            FooterByteCache.Key fkHuge = new FooterByteCache.Key(STUB_IDENTITY, "s3://bucket/a/f2.parquet", 128L, "v1");
            FooterByteCache.Key fkHugeLoad = new FooterByteCache.Key(STUB_IDENTITY, "s3://bucket/a/f3.parquet", 128L, "v1");
            fb.put(fk1, new byte[64]);
            assertEquals(1, footerBytes.get());
            fb.put(fk1, new byte[64]);
            assertEquals("replacement in FooterByteCache must not increment observer", 1, footerBytes.get());
            fb.put(fkHuge, new byte[2048]);
            fb.getOrLoad(fkHugeLoad, k -> new byte[2048]);
            assertEquals("oversized FooterByteCache entry must not increment observer", 1, footerBytes.get());

            // 4. ParsedFooterCache: absent -> 1; replacement -> 1; oversized -> 1.
            ParsedFooterCache<String> pf = ParsedFooterCache.fromSettings(settings, String::length);
            pf.put(fk1, "small");
            assertEquals(1, parsedFooters.get());
            pf.put(fk1, "small-v2");
            assertEquals("replacement in ParsedFooterCache must not increment observer", 1, parsedFooters.get());
            pf.put(fkHuge, "x".repeat(2048));
            pf.getOrLoad(fkHugeLoad, k -> "x".repeat(2048));
            assertEquals("oversized ParsedFooterCache entry must not increment observer", 1, parsedFooters.get());
        }
    }

    /**
     * Sol R4 #1 pins:
     * (a) multi-page lazy LIST hitting request cap after page 1 stops before fetching page 2 without
     * corrupting in-flight request count, and unreserved I/O never decrements sibling in-flight count;
     * (b) exists() probe hitting 503 stops immediately without issuing a fallback attempt and refunds
     * any unused reserved request capacity.
     */
    public void testLazyMultiPageListTokenReconciliationAndExists503BudgetGate() throws Exception {
        // 1. Token-bound reconciliation: unreserved path + idempotent token release never corrupts sibling inFlightRequests.
        DatasetWarmingService.WarmBudget tokenBudget = new DatasetWarmingService.WarmBudget(10, 4096L, 0L);
        ExternalPlanningIo planningIo = new ExternalPlanningIo();
        FileSplitProvider.WarmingGate tokenGate = new FileSplitProvider.WarmingGate() {
            @Override
            public int maxFooterConcurrency(int defaultConcurrency) {
                return defaultConcurrency;
            }

            @Override
            public IoReservation tryReserveIo(int requestedRequests, long requestedBytes) {
                return tokenBudget.tryReserveIo(requestedRequests, requestedBytes, planningIo, () -> {}, (b, r) -> {});
            }

            @Override
            public void recordUnreservedIo(long actualBytes, long actualRequests) {
                tokenBudget.recordCompletedIo(actualBytes, actualRequests);
            }

            @Override
            public void onThrottled() {
                tokenBudget.stop();
            }
        };
        FileSplitProvider.WarmingGate.IoReservation siblingToken = tokenGate.tryReserveIo(1, 64L);
        assertNotNull(siblingToken);
        assertEquals(1, tokenBudget.inFlightRequestsForTests());
        tokenGate.recordUnreservedIo(32L, 1L);
        assertEquals("unreserved IO must never decrement sibling in-flight reservation", 1, tokenBudget.inFlightRequestsForTests());
        assertEquals(1L, tokenBudget.committedRequestsForTests());
        siblingToken.reconcile(64L, 1L);
        siblingToken.reconcile(64L, 1L);
        assertEquals(0, tokenBudget.inFlightRequestsForTests());
        assertEquals(2L, tokenBudget.committedRequestsForTests());

        // 2. Multi-page lazy LIST with 1-request cap: consumes all page-1 buffered entries, stops before page 2.
        DatasetWarmingService.WarmBudget oneReqBudget = new DatasetWarmingService.WarmBudget(1, 4096L, 0L);
        FileSplitProvider.WarmingGate oneReqGate = new FileSplitProvider.WarmingGate() {
            @Override
            public int maxFooterConcurrency(int defaultConcurrency) {
                return defaultConcurrency;
            }

            @Override
            public IoReservation tryReserveIo(int requestedRequests, long requestedBytes) {
                return oneReqBudget.tryReserveIo(requestedRequests, requestedBytes, new ExternalPlanningIo(), () -> {}, (b, r) -> {});
            }

            @Override
            public void recordUnreservedIo(long actualBytes, long actualRequests) {
                oneReqBudget.recordCompletedIo(actualBytes, actualRequests);
            }

            @Override
            public void onThrottled() {
                oneReqBudget.stop();
            }
        };
        AtomicInteger page1Fetches = new AtomicInteger();
        AtomicInteger page2Fetches = new AtomicInteger();
        StubStorageProvider lazyProvider = new StubStorageProvider() {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                return new StorageIterator() {
                    private int page = 0;
                    private Iterator<StorageEntry> batch;

                    @Override
                    public boolean hasPendingLazyRequest() {
                        return (batch == null || batch.hasNext() == false) && page < 2;
                    }

                    @Override
                    public boolean hasNext() {
                        while (batch == null || batch.hasNext() == false) {
                            if (page == 0) {
                                page = 1;
                                page1Fetches.incrementAndGet();
                                ExternalPlanningIo.addMetadataGet(64L);
                                batch = List.of(
                                    new StorageEntry(StoragePath.of("s3://bucket/p/f1.parquet"), 100L, Instant.EPOCH, "v1"),
                                    new StorageEntry(StoragePath.of("s3://bucket/p/f2.parquet"), 100L, Instant.EPOCH, "v2")
                                ).iterator();
                            } else if (page == 1) {
                                page = 2;
                                page2Fetches.incrementAndGet();
                                ExternalPlanningIo.addMetadataGet(64L);
                                batch = List.of(new StorageEntry(StoragePath.of("s3://bucket/p/f3.parquet"), 100L, Instant.EPOCH, "v3"))
                                    .iterator();
                            } else {
                                return false;
                            }
                        }
                        return true;
                    }

                    @Override
                    public StorageEntry next() {
                        if (hasNext() == false) {
                            throw new NoSuchElementException();
                        }
                        return batch.next();
                    }

                    @Override
                    public void close() {}
                };
            }
        };
        StorageProvider budgetedLazy = BudgetedStorageProvider.wrap(lazyProvider, oneReqGate);
        try (StorageIterator it = budgetedLazy.listObjects(StoragePath.of("s3://bucket/p"), true)) {
            assertTrue(it.hasNext());
            assertEquals("s3://bucket/p/f1.parquet", it.next().path().toString());
            assertTrue("buffered 2nd entry on page 1 must be readable without another request", it.hasNext());
            assertEquals("s3://bucket/p/f2.parquet", it.next().path().toString());
            assertEquals(1, page1Fetches.get());
            assertEquals(0, page2Fetches.get());
            assertEquals(0, oneReqBudget.inFlightRequestsForTests());

            expectThrows(TaskCancelledException.class, it::hasNext);
            assertEquals("page 2 must not be fetched after request cap hit", 0, page2Fetches.get());
            assertEquals("inFlightRequests must remain 0 after page-2 rejection", 0, oneReqBudget.inFlightRequestsForTests());
            assertEquals(1L, oneReqBudget.committedRequestsForTests());
            assertTrue(oneReqBudget.isStopped());
        }

        // 3. exists() reserves worst-case 2 requests, refunds unused on 1-request success, and stops on 503.
        DatasetWarmingService.WarmBudget existsOkBudget = new DatasetWarmingService.WarmBudget(2, 4096L, 0L);
        FileSplitProvider.WarmingGate existsOkGate = new FileSplitProvider.WarmingGate() {
            @Override
            public int maxFooterConcurrency(int defaultConcurrency) {
                return defaultConcurrency;
            }

            @Override
            public IoReservation tryReserveIo(int requestedRequests, long requestedBytes) {
                return existsOkBudget.tryReserveIo(requestedRequests, requestedBytes, new ExternalPlanningIo(), () -> {}, (b, r) -> {});
            }

            @Override
            public void recordUnreservedIo(long actualBytes, long actualRequests) {
                existsOkBudget.recordCompletedIo(actualBytes, actualRequests);
            }

            @Override
            public void onThrottled() {
                existsOkBudget.stop();
            }
        };
        StubStorageProvider okProvider = new StubStorageProvider();
        okProvider.files.put("s3://bucket/ok.parquet", new FileSpec("s3://bucket/ok.parquet", 128L, 0L, "v1"));
        StorageObject okObj = BudgetedStorageProvider.wrap(okProvider, existsOkGate).newObject(StoragePath.of("s3://bucket/ok.parquet"));
        assertTrue(okObj.exists());
        assertEquals(0, existsOkBudget.inFlightRequestsForTests());
        assertEquals("unused 2nd reserved request must be refunded", 1L, existsOkBudget.committedRequestsForTests());

        DatasetWarmingService.WarmBudget exists503Budget = new DatasetWarmingService.WarmBudget(10, 4096L, 0L);
        FileSplitProvider.WarmingGate exists503Gate = new FileSplitProvider.WarmingGate() {
            @Override
            public int maxFooterConcurrency(int defaultConcurrency) {
                return defaultConcurrency;
            }

            @Override
            public IoReservation tryReserveIo(int requestedRequests, long requestedBytes) {
                return exists503Budget.tryReserveIo(requestedRequests, requestedBytes, new ExternalPlanningIo(), () -> {}, (b, r) -> {});
            }

            @Override
            public void recordUnreservedIo(long actualBytes, long actualRequests) {
                exists503Budget.recordCompletedIo(actualBytes, actualRequests);
            }

            @Override
            public void onThrottled() {
                exists503Budget.stop();
            }
        };
        StubStorageProvider throttleProvider = new StubStorageProvider();
        throttleProvider.existsException = p -> new ExternalUnavailableException(
            ExternalException.Condition.STORE_THROTTLED,
            p,
            "HTTP 503",
            "",
            true,
            10L
        );
        StorageObject throttleObj = BudgetedStorageProvider.wrap(throttleProvider, exists503Gate)
            .newObject(StoragePath.of("s3://bucket/ex503.parquet"));
        expectThrows(ExternalUnavailableException.class, throttleObj::exists);
        assertEquals("exists() 503 must issue exactly 1 attempt with no fallback", 1, throttleProvider.existsCalls.get());
        assertTrue(exists503Budget.isStopped());
        assertEquals(0, exists503Budget.inFlightRequestsForTests());
        assertEquals(1L, exists503Budget.committedRequestsForTests());
    }

    public void testClusterChangedTriggersWarmingOnDatasetCreationAndReEnable() throws Exception {
        Settings settings = baseSettings(true).build();
        try (Fixture fixture = new Fixture(settings)) {
            fixture.putFile("s3://bucket/created/f1.parquet", 1_000L, "v1");
            fixture.putFile("s3://bucket/reenabled/f1.parquet", 2_000L, "v2");
            fixture.service.start();
            fixture.setRecovered(true);

            // Idle cluster state updates with no datasets do nothing.
            fixture.updateClusterSettings(Settings.builder().put(ExternalSourceCacheSettings.WARMING_ENABLED.getKey(), true).build());
            assertEquals(0, fixture.prewarmCalls.get());
            assertEquals(0, fixture.storage.listCalls.get());

            // Creating a disabled dataset does not trigger warming; creating an enabled one does without recording a hint.
            setMultipleDatasets(
                fixture,
                Map.of(
                    "ds_created",
                    dataset("ds_created", "src1", "s3://bucket/created/*.parquet", true),
                    "ds_closed",
                    dataset("ds_closed", "src1", "s3://bucket/reenabled/*.parquet", false)
                )
            );
            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/created/f1.parquet"));
            });
            assertEquals(1, fixture.prewarmCalls.get());
            assertFalse("PUT _dataset warming must not persist MRU hint", fixture.hintStore.containsDataset("ds_created"));

            // Updating an already-usable dataset without toggling usability does not re-trigger within cooldown;
            // re-enabling the previously closed dataset triggers warming for it.
            setMultipleDatasets(
                fixture,
                Map.of(
                    "ds_created",
                    dataset("ds_created", "src1", "s3://bucket/created/*.parquet", true),
                    "ds_closed",
                    dataset("ds_closed", "src1", "s3://bucket/reenabled/*.parquet", true)
                )
            );
            assertBusy(() -> {
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/created/f1.parquet", "s3://bucket/reenabled/f1.parquet"));
            });
            assertEquals(2, fixture.prewarmCalls.get());
            assertFalse("re-enabled dataset warming must not persist MRU hint", fixture.hintStore.containsDataset("ds_closed"));
        }
    }

    public void testFastReopenAndRecreateWithinCooldownTriggersWarming() throws Exception {
        Settings settings = baseSettings(true).build();
        try (Fixture fixture = new Fixture(settings)) {
            fixture.putFile("s3://bucket/reopen/f1.parquet", 1_000L, "v1");
            fixture.putFile("s3://bucket/reopen2/f2.parquet", 2_000L, "v2");
            fixture.putFile("s3://bucket/reopen_cancel/f3.parquet", 3_000L, "v3");
            AtomicInteger discoverCalls = new AtomicInteger();
            fixture.reader.discoverSplitRangesAsyncHook = obj -> discoverCalls.incrementAndGet();
            fixture.service.start();
            fixture.setRecovered(true);

            // 1. Warm on creation (populates cooldown timestamp).
            fixture.setClusterMetadata(dataset("ds_reopen", "src1", "s3://bucket/reopen/*.parquet", true), dataSource("src1", "s3", true));
            assertBusy(() -> {
                assertEquals(1, fixture.prewarmCalls.get());
                assertEquals(1, discoverCalls.get());
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/reopen/f1.parquet"));
            });

            // Query within cooldown is suppressed.
            fixture.clock.addAndGet(1_000L);
            fixture.service.onQueryUseDataset("ds_reopen", "parquet");
            assertEquals("query within cooldown must be suppressed", 1, fixture.prewarmCalls.get());

            // 2. Disable dataset, then re-enable it WITHIN the cooldown window -> warming must run again.
            fixture.setClusterMetadata(dataset("ds_reopen", "src1", "s3://bucket/reopen/*.parquet", false), dataSource("src1", "s3", true));
            fixture.clock.addAndGet(1_000L);
            fixture.setClusterMetadata(dataset("ds_reopen", "src1", "s3://bucket/reopen/*.parquet", true), dataSource("src1", "s3", true));
            assertBusy(() -> {
                assertEquals(2, fixture.prewarmCalls.get());
                assertEquals(2, discoverCalls.get());
                assertEquals(0, fixture.service.activeWarmCount());
            });

            // 3. Delete the dataset (leaving empty DatasetMetadata) and recreate it WITHIN cooldown -> warming must run again.
            fixture.reader.warmedPaths.clear();
            fixture.setClusterMetadata(null, dataSource("src1", "s3", true));
            fixture.clock.addAndGet(1_000L);
            fixture.setClusterMetadata(dataset("ds_reopen", "src1", "s3://bucket/reopen2/*.parquet", true), dataSource("src1", "s3", true));
            assertBusy(() -> {
                assertEquals(3, fixture.prewarmCalls.get());
                assertEquals(3, discoverCalls.get());
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/reopen2/f2.parquet"));
            });

            // 4. Mid-warm cancellation via disable followed immediately by re-enable within cooldown while the
            // cancelled old run is still unwinding in activeTargets -> replacement registers, survives oldRun.finish(), and runs.
            fixture.reader.warmedPaths.clear();
            CountDownLatch inListing = new CountDownLatch(1);
            CountDownLatch oldCancelHookFired = new CountDownLatch(1);
            CountDownLatch releaseOldRun = new CountDownLatch(1);
            AtomicBoolean newRunResolved = new AtomicBoolean();
            fixture.storage.onListHook = () -> {
                try (Releasable ignored = StorageRetryCancellation.registerCancel(oldCancelHookFired::countDown)) {
                    inListing.countDown();
                    try {
                        assertTrue("cancel hook must fire on dataset disable", oldCancelHookFired.await(10, TimeUnit.SECONDS));
                        assertTrue("test must release cancelled old run", releaseOldRun.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            };
            fixture.setClusterMetadata(null, dataSource("src1", "s3", true));
            fixture.clock.addAndGet(1_000L);
            fixture.setClusterMetadata(
                dataset("ds_reopen", "src1", "s3://bucket/reopen_cancel/*.parquet", true),
                dataSource("src1", "s3", true)
            );
            assertTrue("warming did not enter listing", inListing.await(10, TimeUnit.SECONDS));
            assertEquals(4, fixture.prewarmCalls.get());

            fixture.storage.onListHook = null;
            fixture.setClusterMetadata(
                dataset("ds_reopen", "src1", "s3://bucket/reopen_cancel/*.parquet", false),
                dataSource("src1", "s3", true)
            );
            assertTrue("old run did not receive cancel", oldCancelHookFired.await(10, TimeUnit.SECONDS));
            assertEquals("cancelled old run must still be parked in activeTargets", 1, fixture.service.activeWarmCount());

            fixture.service.setResolveTargetHookForTests(targetId -> {
                if ("dataset:ds_reopen".equals(targetId)) {
                    newRunResolved.set(true);
                }
            });
            fixture.clock.addAndGet(500L);
            fixture.setClusterMetadata(
                dataset("ds_reopen", "src1", "s3://bucket/reopen_cancel/*.parquet", true),
                dataSource("src1", "s3", true)
            );
            // Wait until the reopen has registered its replacement WarmRun in activeTargets (either queued behind
            // oldRun's permit or already resolved) BEFORE releasing the cancelled old run.
            assertBusy(() -> {
                assertEquals(5, fixture.prewarmCalls.get());
                assertTrue(
                    "reopen replacement must register in activeTargets while old run is still blocked",
                    fixture.service.pendingWarmStartCountForTests() == 1 || newRunResolved.get()
                );
            });
            assertEquals(1, fixture.service.activeWarmCount());

            releaseOldRun.countDown();
            assertBusy(() -> {
                assertEquals(5, fixture.prewarmCalls.get());
                assertEquals(4, discoverCalls.get());
                assertEquals(0, fixture.service.activeWarmCount());
                assertThat(fixture.reader.warmedPaths, contains("s3://bucket/reopen_cancel/f3.parquet"));
            });
            fixture.service.setResolveTargetHookForTests(null);
        }
    }

    private static void setMultipleDatasets(Fixture fixture, Map<String, Dataset> datasets) {
        ProjectMetadata pb = ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("src1", dataSource("src1", "s3", true))))
            .putCustom(DatasetMetadata.TYPE, new DatasetMetadata(datasets))
            .build();
        ClusterState next = ClusterState.builder(fixture.clusterService.state())
            .metadata(Metadata.builder(fixture.clusterService.state().metadata()).put(pb))
            .build();
        ClusterServiceUtils.setState(fixture.clusterService, next);
    }

    private static long cacheStat(ExternalSourceCacheService cacheService, String key) {
        Object value = cacheService.usageStats().get(key);
        return value instanceof Number n ? n.longValue() : 0L;
    }

    static StorageProviderFactory stubStorageProviderFactory(StorageProvider provider) {
        return new StorageProviderFactory() {
            @Override
            public StorageProvider create(Settings settings) {
                return provider;
            }

            @Override
            public Configured<StorageProvider> createTrackingConsumedKeys(Settings settings, Map<String, Object> config) {
                if (config == null || config.isEmpty()) {
                    return Configured.empty(provider);
                }
                return new Configured<>(
                    provider,
                    Set.copyOf(config.keySet()),
                    Configured.identityOf(config, Set.of("endpoint", "region")),
                    ""
                );
            }
        };
    }

    private Settings.Builder baseSettings(boolean warmingEnabled) {
        return Settings.builder()
            .put(ExternalSourceCacheSettings.CACHE_ENABLED.getKey(), true)
            .put(ExternalSourceCacheSettings.CACHE_SIZE.getKey(), "10mb")
            .put(ExternalSourceCacheSettings.FOOTER_CACHE_SIZE.getKey(), "10mb")
            .put(ExternalSourceCacheSettings.FOOTER_PARSED_CACHE_SIZE.getKey(), "10mb")
            .put(ExternalSourceCacheSettings.LISTING_TTL.getKey(), "5m")
            .put(ExternalSourceCacheSettings.FOOTER_CACHE_TTL.getKey(), "5m")
            .put(ExternalSourceCacheSettings.WARMING_ENABLED.getKey(), warmingEnabled);
    }

    static Dataset dataset(String name, String dataSourceName, String resource, boolean open) {
        return new Dataset(name, new DataSourceReference(dataSourceName), resource, null, Map.of(), null, open);
    }

    static DataSource dataSource(String name, String type, boolean open) {
        return new DataSource(name, type, null, Map.of("endpoint", new DataSourceSetting("http://127.0.0.1:9999", false)), open);
    }

    final class Fixture implements AutoCloseable {
        final ThreadPool threadPool;
        final ClusterService clusterService;
        final ExternalSourceCacheService cacheService;
        final DatasetListingService listingService;
        final StubStorageProvider storage = new StubStorageProvider();
        final StubRangeAwareReader reader;
        final BlockFactory bf;
        final DataSourceModule module;
        final RecentUseHintStore hintStore;
        final CircuitBreaker requestBreaker = new NoopCircuitBreaker("request");
        final AtomicInteger prewarmCalls = new AtomicInteger();
        final AtomicLong clock = new AtomicLong(1_000_000L);
        final DatasetWarmingService service;

        Fixture(Settings settings) throws Exception {
            this(settings, (Function<ExecutorService, ExecutorService>) null, null, null);
        }

        Fixture(Settings settings, @Nullable ExternalByteCache externalByteCache) throws Exception {
            this(settings, null, null, externalByteCache);
        }

        Fixture(Settings settings, @Nullable Function<ExecutorService, ExecutorService> ioExecutorWrapper) throws Exception {
            this(settings, ioExecutorWrapper, null, null);
        }

        Fixture(
            Settings settings,
            @Nullable Function<ExecutorService, ExecutorService> ioExecutorWrapper,
            @Nullable DatasetWarmingService.PollScheduler pollScheduler
        ) throws Exception {
            this(settings, ioExecutorWrapper, pollScheduler, null);
        }

        Fixture(
            Settings settings,
            @Nullable Function<ExecutorService, ExecutorService> ioExecutorWrapper,
            @Nullable DatasetWarmingService.PollScheduler pollScheduler,
            @Nullable ExternalByteCache externalByteCache
        ) throws Exception {
            if (ExternalSourceCacheSettings.WARMING_ENABLED.get(settings)) {
                assumeTrue(
                    "requires esql_external_cache_warming feature flag",
                    ExternalSourceCacheSettings.WARMING_FEATURE_FLAG.isEnabled()
                );
            }
            threadPool = new TestThreadPool(
                getTestName(),
                new FixedExecutorBuilder(settings, IO_POOL, 4, 100, IO_POOL, EsExecutors.TaskTrackingConfig.DEFAULT)
            ) {
                private volatile ExecutorService wrappedIo;

                @Override
                public ExecutorService executor(String name) {
                    ExecutorService delegate = super.executor(name);
                    if (ioExecutorWrapper != null && IO_POOL.equals(name)) {
                        ExecutorService cached = wrappedIo;
                        if (cached == null) {
                            cached = ioExecutorWrapper.apply(delegate);
                            wrappedIo = cached;
                        }
                        return cached;
                    }
                    return delegate;
                }
            };
            try {
                Set<Setting<?>> registeredSettings = new HashSet<>(Federation.settings(true));
                registeredSettings.addAll(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
                this.clusterService = ClusterServiceUtils.createClusterService(
                    threadPool,
                    new ClusterSettings(settings, registeredSettings)
                );
                this.cacheService = new ExternalSourceCacheService(settings, () -> TimeUnit.MILLISECONDS.toNanos(clock.get()), true);
                this.listingService = new DatasetListingService(
                    settings,
                    cacheService,
                    () -> ExternalSourceSettings.MAX_DISCOVERED_FILES.get(settings),
                    () -> ExternalSourceSettings.MAX_GLOB_EXPANSION.get(settings),
                    () -> ExternalSourceSettings.MAX_LISTED_OBJECTS.get(settings),
                    () -> ExternalSourceSettings.MAX_DIRECTORY_LISTINGS.get(settings)
                );
                this.reader = new StubRangeAwareReader(settings);
                this.bf = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(requestBreaker).build();
                DataSourcePlugin plugin = new DataSourcePlugin() {
                    @Override
                    public Set<String> supportedSchemes() {
                        return Set.of("s3");
                    }

                    @Override
                    public Set<FormatSpec> formatSpecs() {
                        return Set.of(FormatSpec.of("parquet", ".parquet"));
                    }

                    @Override
                    public Map<String, StorageProviderFactory> storageProviders(Settings s) {
                        return Map.of("s3", stubStorageProviderFactory(storage));
                    }

                    @Override
                    public Map<String, FormatReaderFactory> formatReaders(Settings s) {
                        return Map.of("parquet", (s1, bf1) -> reader);
                    }

                    @Override
                    public ExternalByteCache externalByteCache(Settings s) {
                        return externalByteCache;
                    }
                };
                List<DataSourcePlugin> plugins = List.of(plugin);
                this.module = new DataSourceModule(
                    plugins,
                    DataSourceCapabilities.build(plugins),
                    settings,
                    bf,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    new DataSourceCredentials(PASS_THROUGH_ENCRYPTION),
                    () -> false,
                    null,
                    null,
                    null,
                    MeterRegistry.NOOP,
                    LocalFileAccess.UNRESTRICTED,
                    threadPool.executor(IO_POOL),
                    listingService
                );
                this.hintStore = new RecentUseHintStore((NodeEnvironment) null, threadPool, Set.of(), clock::get);
                OnlinePrewarmingService prewarming = new OnlinePrewarmingService() {
                    @Override
                    public void prewarm(org.elasticsearch.index.shard.IndexShard indexShard) {}

                    @Override
                    public void prewarmResource(String resourceType, String resourceId, Runnable trigger) {
                        prewarmCalls.incrementAndGet();
                        trigger.run();
                    }
                };
                this.service = new DatasetWarmingService(
                    settings,
                    clusterService,
                    threadPool,
                    module,
                    cacheService,
                    listingService,
                    prewarming,
                    hintStore,
                    requestBreaker,
                    bf,
                    IO_POOL,
                    () -> 0L,
                    clock::get,
                    pollScheduler,
                    DatasetWarmingService.DEFAULT_ACTIVE_RECENCY_WINDOW_MS
                );
            } catch (Throwable t) {
                terminate(threadPool);
                throw t;
            }
        }

        Executor ioExecutor() {
            return threadPool.executor(IO_POOL);
        }

        DataSourceUsageAccumulator accumulator() {
            return module.externalSourceMetrics().usageAccumulator();
        }

        void putFile(String path, long modifiedMillis, @Nullable String version) {
            storage.files.put(path, new FileSpec(path, 128L, modifiedMillis, version));
        }

        void setClusterMetadata(@Nullable Dataset dataset, DataSource dataSource) {
            ProjectMetadata.Builder pb = ProjectMetadata.builder(ProjectId.DEFAULT)
                .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of(dataSource.name(), dataSource)));
            if (dataset != null) {
                pb.putCustom(DatasetMetadata.TYPE, new DatasetMetadata(Map.of(dataset.name(), dataset)));
            } else {
                pb.putCustom(DatasetMetadata.TYPE, DatasetMetadata.EMPTY);
            }
            ClusterState next = ClusterState.builder(clusterService.state())
                .metadata(Metadata.builder(clusterService.state().metadata()).put(pb.build()))
                .build();
            ClusterServiceUtils.setState(clusterService, next);
        }

        void setRecovered(boolean recovered) {
            ClusterBlocks.Builder blocks = ClusterBlocks.builder();
            if (recovered == false) {
                blocks.addGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK);
            }
            ClusterState next = ClusterState.builder(clusterService.state()).blocks(blocks.build()).build();
            ClusterServiceUtils.setState(clusterService, next);
        }

        void updateClusterSettings(Settings transientSettings) {
            Settings merged = Settings.builder().put(clusterService.state().metadata().transientSettings()).put(transientSettings).build();
            ClusterState next = ClusterState.builder(clusterService.state())
                .metadata(Metadata.builder(clusterService.state().metadata()).transientSettings(merged))
                .build();
            ClusterServiceUtils.setState(clusterService, next);
        }

        @Override
        public void close() throws Exception {
            service.stop();
            service.close();
            hintStore.close();
            cacheService.close();
            module.close();
            clusterService.close();
            terminate(threadPool);
        }
    }

    static final class ScheduledPollTask implements Scheduler.ScheduledCancellable {
        final TimeValue delay;
        final Runnable command;
        final AtomicBoolean cancelled = new AtomicBoolean();

        ScheduledPollTask(TimeValue delay, Runnable command) {
            this.delay = delay;
            this.command = command;
        }

        @Override
        public boolean cancel() {
            return cancelled.compareAndSet(false, true);
        }

        @Override
        public boolean isCancelled() {
            return cancelled.get();
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return unit.convert(delay.millis(), TimeUnit.MILLISECONDS);
        }

        @Override
        public int compareTo(java.util.concurrent.Delayed o) {
            return Long.compare(getDelay(TimeUnit.NANOSECONDS), o.getDelay(TimeUnit.NANOSECONDS));
        }
    }

    static final class TestPollScheduler implements DatasetWarmingService.PollScheduler {
        private final List<ScheduledPollTask> tasks = new ArrayList<>();

        @Override
        public synchronized Scheduler.ScheduledCancellable schedule(TimeValue delay, Runnable command) {
            ScheduledPollTask task = new ScheduledPollTask(delay, command);
            tasks.add(task);
            return task;
        }

        synchronized int pendingCount() {
            int count = 0;
            for (ScheduledPollTask task : tasks) {
                if (task.isCancelled() == false) {
                    count++;
                }
            }
            return count;
        }

        synchronized TimeValue lastDelay() {
            return tasks.get(tasks.size() - 1).delay;
        }

        synchronized ScheduledPollTask lastTask() {
            return tasks.get(tasks.size() - 1);
        }

        void fireNext() {
            ScheduledPollTask next = null;
            synchronized (this) {
                for (ScheduledPollTask task : tasks) {
                    if (task.isCancelled() == false) {
                        next = task;
                        break;
                    }
                }
                if (next != null) {
                    tasks.remove(next);
                }
            }
            if (next != null) {
                next.command.run();
            }
        }
    }

    record FileSpec(String path, long size, long modifiedMillis, @Nullable String version) {}

    static class StubStorageProvider implements StorageProvider {
        @FunctionalInterface
        interface AsyncReadHook {
            @Nullable
            Releasable start(
                StoragePath path,
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            );
        }

        final Map<String, FileSpec> files = new HashMap<>();
        final AtomicInteger listCalls = new AtomicInteger();
        final AtomicInteger readCalls = new AtomicInteger();
        final AtomicInteger existsCalls = new AtomicInteger();
        volatile Runnable onListHook;
        @Nullable
        volatile Function<StoragePath, Exception> listException;
        @Nullable
        volatile Function<StoragePath, Exception> readException;
        @Nullable
        volatile Function<StoragePath, Exception> existsException;
        @Nullable
        volatile AsyncReadHook startReadBytesAsyncHook;

        @Override
        public StorageObject newObject(StoragePath path) {
            return newObject(path, -1L, Instant.EPOCH, null);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return newObject(path, length, Instant.EPOCH, null);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return newObject(path, length, lastModified, null);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, @Nullable Instant lastModified, @Nullable String version) {
            FileSpec spec = files.get(path.toString());
            long len = spec != null ? spec.size() : Math.max(length, 16L);
            long knownLen = length >= 0L ? length : StorageObject.READ_TO_END;
            String effectiveVersion = version != null ? version : (spec != null ? spec.version() : null);
            return new StorageObject() {
                @Override
                public StorageIdentity storageIdentity() {
                    return STUB_IDENTITY;
                }

                @Override
                public long knownLength() {
                    return knownLen;
                }

                @Override
                public InputStream newStream(long position, long lenToRead) throws IOException {
                    readCalls.incrementAndGet();
                    Function<StoragePath, Exception> readExc = readException;
                    if (readExc != null) {
                        Exception exc = readExc.apply(path);
                        if (exc != null) {
                            if (exc instanceof IOException ioe) {
                                throw ioe;
                            }
                            throw ExceptionsHelper.convertToRuntime(exc);
                        }
                    }
                    int count = (int) Math.max(4L, Math.min(lenToRead, 1024L * 1024L));
                    byte[] payload = new byte[count];
                    byte[] magic = "PAR1".getBytes(StandardCharsets.UTF_8);
                    System.arraycopy(magic, 0, payload, 0, magic.length);
                    return new ByteArrayInputStream(payload);
                }

                @Override
                public long length() {
                    return len;
                }

                @Override
                public Instant lastModified() {
                    return lastModified != null ? lastModified : Instant.EPOCH;
                }

                @Override
                public StoragePath path() {
                    return path;
                }

                @Override
                public @Nullable String version() {
                    return effectiveVersion;
                }

                @Override
                public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

                @Override
                public boolean exists() {
                    return StubStorageProvider.this.exists(path);
                }

                @Override
                public Releasable startReadBytesAsync(
                    long position,
                    long length,
                    DirectBufferFactory factory,
                    Executor executor,
                    ActionListener<DirectReadBuffer> listener
                ) {
                    AsyncReadHook hook = startReadBytesAsyncHook;
                    if (hook != null) {
                        Releasable custom = hook.start(path, position, length, factory, executor, listener);
                        if (custom != null) {
                            return custom;
                        }
                    }
                    return StorageObject.super.startReadBytesAsync(position, length, factory, executor, listener);
                }
            };
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            listCalls.incrementAndGet();
            ExternalPlanningIo.addRequest(128L);
            Runnable hook = onListHook;
            if (hook != null) {
                hook.run();
            }
            Function<StoragePath, Exception> excFn = listException;
            if (excFn != null) {
                Exception exc = excFn.apply(prefix);
                if (exc != null) {
                    throw ExceptionsHelper.convertToRuntime(exc);
                }
            }
            String p = prefix.toString();
            List<StorageEntry> matching = new ArrayList<>();
            for (FileSpec spec : files.values()) {
                if (spec.path().startsWith(p)) {
                    matching.add(
                        new StorageEntry(
                            StoragePath.of(spec.path()),
                            spec.size(),
                            Instant.ofEpochMilli(spec.modifiedMillis()),
                            spec.version()
                        )
                    );
                }
            }
            Iterator<StorageEntry> it = matching.iterator();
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
            return new StorageChildren(List.of(), List.of());
        }

        @Override
        public boolean exists(StoragePath path) {
            existsCalls.incrementAndGet();
            Function<StoragePath, Exception> excFn = existsException;
            if (excFn != null) {
                Exception exc = excFn.apply(path);
                if (exc != null) {
                    throw ExceptionsHelper.convertToRuntime(exc);
                }
            }
            return files.containsKey(path.toString());
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public void close() {}
    }

    static class StubRangeAwareReader implements RangeAwareFormatReader {
        @FunctionalInterface
        interface AsyncSplitDiscoverer {
            void discover(StorageObject object, Executor executor, ActionListener<List<SplitRange>> listener);
        }

        private final FooterByteCache footerBytes;
        final ParsedFooterCache<List<SplitRange>> parsedFooters;
        final List<String> warmedPaths = new CopyOnWriteArrayList<>();
        volatile double forcedFillRatio = -1.0;
        volatile boolean twoGetFooter = false;
        volatile int footerReadBytes = 64;
        @Nullable
        volatile Runnable onMetadataHook;
        @Nullable
        volatile Runnable onFooterLoadHook;
        @Nullable
        volatile Consumer<StorageObject> discoverSplitRangesAsyncHook;
        @Nullable
        volatile AsyncSplitDiscoverer customDiscoverSplitRangesAsync;
        @Nullable
        volatile Error syncThrowInDiscoverAsync;

        StubRangeAwareReader(Settings settings) {
            this.footerBytes = FooterByteCache.fromSettings(settings);
            this.parsedFooters = ParsedFooterCache.fromSettings(settings, ranges -> 128L);
        }

        @Override
        public String formatName() {
            return "parquet";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".parquet");
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
            return Configured.empty(this);
        }

        @Override
        public SourceMetadata metadata(StorageObject object) throws IOException {
            Runnable hook = onMetadataHook;
            if (hook != null) {
                hook.run();
            }
            try (InputStream in = object.newStream(0L, 32L)) {
                in.readAllBytes();
            }
            return new SimpleSourceMetadata(List.of(datasetColumn("id", DataType.LONG, true)), "parquet", object.path().toString());
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            return emptyPageIterator();
        }

        @Override
        public List<SplitRange> discoverSplitRanges(StorageObject object) throws IOException {
            FooterByteCache.Key key = FooterByteCache.Key.keyFor(object);
            if (key == null) {
                try (InputStream in = object.newStream(0L, footerReadBytes)) {
                    in.readAllBytes();
                }
                warmedPaths.add(object.path().toString());
                return List.of(new SplitRange(0L, object.length()));
            }
            try {
                return parsedFooters.getOrLoad(key, k -> {
                    footerBytes.getOrLoad(k, fk -> {
                        Runnable footerHook = onFooterLoadHook;
                        if (footerHook != null) {
                            footerHook.run();
                        }
                        if (twoGetFooter) {
                            long tailPos = Math.max(0L, object.length() - 32L);
                            try (InputStream tail = object.newStream(tailPos, 32L)) {
                                tail.readAllBytes();
                            }
                        }
                        byte[] loaded;
                        try (InputStream in = object.newStream(0L, footerReadBytes)) {
                            loaded = in.readAllBytes();
                        }
                        return loaded;
                    });
                    warmedPaths.add(object.path().toString());
                    return List.of(new SplitRange(0L, object.length()));
                });
            } catch (Exception e) {
                throw new IOException("failed to load stub footer", e);
            }
        }

        @Override
        public void discoverSplitRangesAsync(StorageObject object, Executor executor, ActionListener<List<SplitRange>> listener) {
            Error syncErr = syncThrowInDiscoverAsync;
            if (syncErr != null) {
                throw syncErr;
            }
            AsyncSplitDiscoverer custom = customDiscoverSplitRangesAsync;
            if (custom != null) {
                custom.discover(object, executor, listener);
                return;
            }
            executor.execute(() -> {
                try {
                    Consumer<StorageObject> hook = discoverSplitRangesAsyncHook;
                    if (hook != null) {
                        hook.accept(object);
                    }
                    listener.onResponse(discoverSplitRanges(object));
                } catch (Throwable t) {
                    listener.onFailure(t instanceof Exception e ? e : new ElasticsearchException("discoverSplitRangesAsync failed", t));
                }
            });
        }

        @Override
        public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
            return emptyPageIterator();
        }

        @Override
        public double maxCacheFillRatio() {
            if (forcedFillRatio >= 0.0) {
                return forcedFillRatio;
            }
            double fb = footerBytes.maxWeightBytes() > 0L ? (double) footerBytes.weightBytes() / footerBytes.maxWeightBytes() : 0.0;
            double pf = parsedFooters.maxWeightBytes() > 0L ? (double) parsedFooters.weightBytes() / parsedFooters.maxWeightBytes() : 0.0;
            return Math.max(fb, pf);
        }

        @Override
        public void close() {}

        private static CloseableIterator<Page> emptyPageIterator() {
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
    }

    private static ExecutorService wrapIoExecute(ExecutorService delegate, Consumer<Runnable> onExecute) {
        return new ExecutorService() {
            @Override
            public void shutdown() {
                delegate.shutdown();
            }

            @Override
            public List<Runnable> shutdownNow() {
                return delegate.shutdownNow();
            }

            @Override
            public boolean isShutdown() {
                return delegate.isShutdown();
            }

            @Override
            public boolean isTerminated() {
                return delegate.isTerminated();
            }

            @Override
            public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
                return delegate.awaitTermination(timeout, unit);
            }

            @Override
            public <T> Future<T> submit(Callable<T> task) {
                return delegate.submit(task);
            }

            @Override
            public <T> Future<T> submit(Runnable task, T result) {
                return delegate.submit(task, result);
            }

            @Override
            public Future<?> submit(Runnable task) {
                return delegate.submit(task);
            }

            @Override
            public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks) throws InterruptedException {
                return delegate.invokeAll(tasks);
            }

            @Override
            public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit)
                throws InterruptedException {
                return delegate.invokeAll(tasks, timeout, unit);
            }

            @Override
            public <T> T invokeAny(Collection<? extends Callable<T>> tasks) throws InterruptedException, ExecutionException {
                return delegate.invokeAny(tasks);
            }

            @Override
            public <T> T invokeAny(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit) throws InterruptedException,
                ExecutionException, TimeoutException {
                return delegate.invokeAny(tasks, timeout, unit);
            }

            @Override
            public void execute(Runnable command) {
                onExecute.accept(command);
            }
        };
    }
}
