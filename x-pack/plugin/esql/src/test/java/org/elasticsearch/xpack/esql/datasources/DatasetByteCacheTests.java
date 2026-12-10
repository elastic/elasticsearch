/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.logging.log4j.Level;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.threadpool.ExecutorBuilder;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * How {@link DatasetByteCache} starts from node settings: off by default, and what a node with it on or off leaves behind.
 */
public class DatasetByteCacheTests extends ESTestCase {

    private static final Settings ENABLED = Settings.builder()
        .put(DatasetByteCache.MAX_SIZE.getKey(), ByteSizeValue.ofMb(2).getStringRep())
        .put(DatasetByteCache.REGION_SIZE.getKey(), ByteSizeValue.ofMb(1).getStringRep())
        .build();

    public void testOffByDefault() throws Exception {
        assertEquals(0L, DatasetByteCache.MAX_SIZE.get(Settings.EMPTY).getBytes());
        assertEquals(0L, DatasetByteCache.resolveSize(Settings.EMPTY, ByteSizeValue.ofTb(1).getBytes()));
        assertTrue("no fill pool without the cache", DatasetByteCache.fillExecutorBuilders(Settings.EMPTY).isEmpty());
        try (NodeEnvironment environment = singlePathEnvironment()) {
            ThreadPool threadPool = new TestThreadPool(getTestName());
            try {
                assertNull(DatasetByteCache.create(Settings.EMPTY, environment, threadPool, MeterRegistry.NOOP));
            } finally {
                terminate(threadPool);
            }
        }
    }

    /** With the feature flag off the cache has no settings, no fill pool and no file, whatever its size is set to. */
    public void testFeatureFlagOff() throws Exception {
        assertTrue(DatasetByteCache.settings(false).isEmpty());
        assertTrue(DatasetByteCache.fillExecutorBuilders(ENABLED, false).isEmpty());
        try (NodeEnvironment environment = singlePathEnvironment()) {
            // With the fill pool there, so that only the flag stops the cache from starting.
            ThreadPool threadPool = new TestThreadPool(getTestName(), fillPools(ENABLED));
            try {
                assertNull(DatasetByteCache.create(ENABLED, environment, threadPool, MeterRegistry.NOOP, false));
                assertFalse(Files.exists(environment.nodeDataPaths()[0].resolve(DatasetByteCache.CACHE_FILE_NAME)));
            } finally {
                terminate(threadPool);
            }
        }
    }

    public void testSettingsRegisteredWithTheFeatureFlagOn() {
        assertEquals(
            List.of(DatasetByteCache.MAX_SIZE, DatasetByteCache.MAX_SIZE_RATIO_TO_TOTAL_SPACE, DatasetByteCache.REGION_SIZE),
            DatasetByteCache.settings(true)
        );
    }

    public void testSizeFromMaxSizeAlone() {
        Settings settings = Settings.builder().put(DatasetByteCache.MAX_SIZE.getKey(), "200gb").build();
        assertEquals(ByteSizeValue.ofGb(200).getBytes(), DatasetByteCache.resolveSize(settings, ByteSizeValue.ofTb(1).getBytes()));
    }

    /** The ratio is a share of the filesystem's total size, as ClickHouse's {@code max_size_ratio_to_total_space} is. */
    public void testSizeFromRatioAlone() {
        Settings settings = Settings.builder().put(DatasetByteCache.MAX_SIZE_RATIO_TO_TOTAL_SPACE.getKey(), 0.25).build();
        assertEquals(ByteSizeValue.ofGb(250).getBytes(), DatasetByteCache.resolveSize(settings, ByteSizeValue.ofGb(1000).getBytes()));
    }

    public void testSizeFromBothIsTheSmaller() {
        Settings settings = Settings.builder()
            .put(DatasetByteCache.MAX_SIZE.getKey(), "200gb")
            .put(DatasetByteCache.MAX_SIZE_RATIO_TO_TOTAL_SPACE.getKey(), 0.5)
            .build();
        assertEquals("the size is smaller", ByteSizeValue.ofGb(200).getBytes(), DatasetByteCache.resolveSize(settings, 1L << 40));
        assertEquals("the share is smaller", ByteSizeValue.ofGb(100).getBytes(), DatasetByteCache.resolveSize(settings, 200L << 30));
    }

    public void testRatioOutOfRangeIsRejected() {
        for (String ratio : List.of("0", "-0.5", "1.01", "-1")) {
            Settings settings = Settings.builder().put(DatasetByteCache.MAX_SIZE_RATIO_TO_TOTAL_SPACE.getKey(), ratio).build();
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> DatasetByteCache.MAX_SIZE_RATIO_TO_TOTAL_SPACE.get(settings)
            );
            assertTrue(e.getMessage(), e.getMessage().contains("must be above 0 and at most 1"));
        }
        Settings whole = Settings.builder().put(DatasetByteCache.MAX_SIZE_RATIO_TO_TOTAL_SPACE.getKey(), "1").build();
        assertEquals(1.0, DatasetByteCache.MAX_SIZE_RATIO_TO_TOTAL_SPACE.get(whole), 0.0);
    }

    /** A ratio resolves against the total size of the data path's filesystem, the one the blob cache probes. */
    public void testRatioResolvesAgainstTheDataPathFilesystem() throws Exception {
        try (NodeEnvironment environment = singlePathEnvironment()) {
            long total = SharedBlobCacheService.totalFsSize(environment);
            Settings settings = Settings.builder().put(DatasetByteCache.MAX_SIZE_RATIO_TO_TOTAL_SPACE.getKey(), 0.001).build();
            assertEquals((long) (0.001 * total), DatasetByteCache.resolveSize(settings, total));
        }
    }

    /**
     * The blob cache admits a positive size only on nodes with the frozen, search or indexing role; this cache starts on any node,
     * here one with only the hot role and one with no role at all.
     */
    public void testCacheStartsWhateverTheNodeRoles() throws Exception {
        for (List<String> roles : List.of(List.of("data_hot"), List.<String>of())) {
            Settings settings = Settings.builder().put(ENABLED).putList("node.roles", roles).build();
            try (NodeEnvironment environment = singlePathEnvironment()) {
                ThreadPool threadPool = new TestThreadPool(getTestName(), fillPools(settings));
                try (DatasetByteCache cache = DatasetByteCache.create(settings, environment, threadPool, MeterRegistry.NOOP, true)) {
                    assertNotNull("roles " + roles, cache);
                } finally {
                    terminate(threadPool);
                }
            }
        }
    }

    /** The counters reach the meter registry under the cache's own names, enough to derive a hit rate. */
    public void testCountersAreReportedToTheMeterRegistry() throws Exception {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        try (NodeEnvironment environment = singlePathEnvironment()) {
            ThreadPool threadPool = new TestThreadPool(getTestName(), fillPools(ENABLED));
            try (DatasetByteCache cache = DatasetByteCache.create(ENABLED, environment, threadPool, registry, true)) {
                assertNotNull(cache);
                cache.counters().asyncHits.add(3);
                cache.counters().blockingHits.add(1);
                cache.counters().asyncMisses.add(2);
                cache.counters().readBytes.add(4096);
                cache.counters().fillBytes.add(1024);
                cache.counters().fillRequests.add(5);
                registry.getRecorder().collect();

                assertEquals(4L, sum(registry, InstrumentType.LONG_ASYNC_COUNTER, DatasetByteCacheMetrics.HITS));
                assertEquals(2L, sum(registry, InstrumentType.LONG_ASYNC_COUNTER, DatasetByteCacheMetrics.MISSES));
                assertEquals(4096L, sum(registry, InstrumentType.LONG_ASYNC_COUNTER, DatasetByteCacheMetrics.READ_BYTES));
                assertEquals(1024L, sum(registry, InstrumentType.LONG_ASYNC_COUNTER, DatasetByteCacheMetrics.FILL_BYTES));
                assertEquals(5L, sum(registry, InstrumentType.LONG_ASYNC_COUNTER, DatasetByteCacheMetrics.FILL_REQUESTS));
                assertEquals(0L, sum(registry, InstrumentType.LONG_ASYNC_COUNTER, DatasetByteCacheMetrics.EVICTIONS));
                assertEquals(
                    ByteSizeValue.ofMb(2).getBytes(),
                    sum(registry, InstrumentType.LONG_ASYNC_GAUGE, DatasetByteCacheMetrics.SIZE)
                );
            } finally {
                terminate(threadPool);
            }
        }
    }

    /** A node without the cache registers no instrument. */
    public void testCacheOffRegistersNoMetrics() throws Exception {
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        try (NodeEnvironment environment = singlePathEnvironment()) {
            ThreadPool threadPool = new TestThreadPool(getTestName());
            try {
                assertNull(DatasetByteCache.create(Settings.EMPTY, environment, threadPool, registry, true));
                for (InstrumentType type : InstrumentType.values()) {
                    assertTrue(type.toString(), registry.getRecorder().getRegisteredMetrics(type).isEmpty());
                }
            } finally {
                terminate(threadPool);
            }
        }
    }

    private static long sum(RecordingMeterRegistry registry, InstrumentType type, String name) {
        return registry.getRecorder().getMeasurements(type, name).stream().mapToLong(Measurement::getLong).sum();
    }

    /** Turning the cache off gives its disk back: the file a start with the cache on left is deleted. */
    public void testCacheOffDeletesTheFileAnEarlierStartLeft() throws Exception {
        try (NodeEnvironment environment = singlePathEnvironment()) {
            Path file = environment.nodeDataPaths()[0].resolve(DatasetByteCache.CACHE_FILE_NAME);
            ThreadPool threadPool = new TestThreadPool(getTestName(), fillPools(ENABLED));
            try {
                DatasetByteCache cache = DatasetByteCache.create(ENABLED, environment, threadPool, MeterRegistry.NOOP, true);
                assertNotNull(cache);
                cache.close();
                Files.write(file, new byte[] { 1, 2, 3 });

                assertNull(DatasetByteCache.create(Settings.EMPTY, environment, threadPool, MeterRegistry.NOOP));
                assertFalse("the cache file is deleted", Files.exists(file));
            } finally {
                terminate(threadPool);
            }
        }
    }

    public void testCacheOnRegistersItsFillPoolAndCreatesItsFile() throws Exception {
        ExecutorBuilder<?>[] pools = fillPools(ENABLED);
        assertEquals(1, pools.length);
        try (NodeEnvironment environment = singlePathEnvironment()) {
            ThreadPool threadPool = new TestThreadPool(getTestName(), pools);
            try (DatasetByteCache cache = DatasetByteCache.create(ENABLED, environment, threadPool, MeterRegistry.NOOP, true)) {
                assertNotNull(cache);
                assertNotNull(threadPool.executor(DatasetByteCache.FILL_THREAD_POOL));
                assertTrue(Files.exists(environment.nodeDataPaths()[0].resolve(DatasetByteCache.CACHE_FILE_NAME)));
            } finally {
                terminate(threadPool);
            }
        }
    }

    /** The counters are diagnostics with no stats API: logged at DEBUG when they change, and not again until they change. */
    @TestLogging(value = "org.elasticsearch.xpack.esql.datasources.DatasetByteCache:DEBUG", reason = "asserts the counters' log line")
    public void testCountersAreLoggedAtDebugWhenTheyChange() throws Exception {
        try (NodeEnvironment environment = singlePathEnvironment()) {
            ThreadPool threadPool = new TestThreadPool(getTestName(), fillPools(ENABLED));
            try (DatasetByteCache cache = DatasetByteCache.create(ENABLED, environment, threadPool, MeterRegistry.NOOP, true)) {
                assertNotNull(cache);
                cache.counters().fillRequests.increment();
                try (MockLog mockLog = MockLog.capture(DatasetByteCache.class)) {
                    mockLog.addExpectation(
                        new MockLog.SeenEventExpectation(
                            "the counters at DEBUG",
                            DatasetByteCache.class.getCanonicalName(),
                            Level.DEBUG,
                            "ES|QL external byte cache counters {*fill_requests=1*}"
                        )
                    );
                    cache.logCountersIfChanged();
                    mockLog.assertAllExpectationsMatched();
                }
                try (MockLog mockLog = MockLog.capture(DatasetByteCache.class)) {
                    mockLog.addExpectation(
                        new MockLog.UnseenEventExpectation(
                            "unchanged counters",
                            DatasetByteCache.class.getCanonicalName(),
                            Level.DEBUG,
                            "ES|QL external byte cache counters*"
                        )
                    );
                    cache.logCountersIfChanged();
                    mockLog.assertAllExpectationsMatched();
                }
            } finally {
                terminate(threadPool);
            }
        }
    }

    /** The cache runs only on a node with one data path. */
    private NodeEnvironment singlePathEnvironment() throws IOException {
        Settings settings = Settings.builder()
            .put(Environment.PATH_HOME_SETTING.getKey(), createTempDir().toAbsolutePath())
            .putList(Environment.PATH_DATA_SETTING.getKey(), createTempDir().toAbsolutePath().toString())
            .build();
        return new NodeEnvironment(settings, TestEnvironment.newEnvironment(settings));
    }

    private static ExecutorBuilder<?>[] fillPools(Settings settings) {
        return DatasetByteCache.fillExecutorBuilders(settings, true).toArray(ExecutorBuilder<?>[]::new);
    }
}
