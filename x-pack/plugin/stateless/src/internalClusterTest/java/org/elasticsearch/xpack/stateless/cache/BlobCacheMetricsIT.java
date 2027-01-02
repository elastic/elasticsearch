/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.TimeRangeBucket;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.blobcache.BlobCacheMetrics;
import org.elasticsearch.blobcache.CachePopulationSource;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.repositories.blobstore.BlobStoreRepository;
import org.elasticsearch.snapshots.mockstore.MockRepository;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.threadpool.ThreadPoolStats;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;

import static org.elasticsearch.blobcache.BlobCacheMetrics.BLOB_CACHE_MISS_AGE;
import static org.elasticsearch.blobcache.BlobCacheMetrics.BLOB_CACHE_MISS_TOTAL;
import static org.elasticsearch.blobcache.BlobCacheMetrics.BLOB_CACHE_READ_AGE;
import static org.elasticsearch.blobcache.BlobCacheMetrics.BLOB_CACHE_READ_TOTAL;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING;
import static org.elasticsearch.index.query.QueryBuilders.matchAllQuery;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.stateless.cache.StatelessOnlinePrewarmingService.STATELESS_ONLINE_PREWARMING_ENABLED;
import static org.elasticsearch.xpack.stateless.recovery.StatelessPrimaryRelocationSourceService.TRANSFER_HOLLOW_COMMIT_METADATA_SETTING;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class BlobCacheMetricsIT extends AbstractBlobCacheMetricsIntegTestCase {

    private static final ByteSizeValue CACHE_REGION_SIZE = ByteSizeValue.ofBytes(8L * SharedBytes.PAGE_SIZE);

    @Override
    protected boolean addMockFsRepository() {
        return false;
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.MOCK)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            // keep region small, so we don't need a massive cache
            .put(SHARED_CACHE_REGION_SIZE_SETTING.getKey(), CACHE_REGION_SIZE)
            .put(SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), CACHE_REGION_SIZE)
            // prevent automatic uploading
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), Integer.MAX_VALUE)
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_SIZE.getKey(), ByteSizeValue.ofGb(1))
            // ensure we have a cache large enough to allow warming
            .put(SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(10L))
            // prevent online prewarming since it creates unwanted noise for the cache miss metric checks
            .put(STATELESS_ONLINE_PREWARMING_ENABLED.getKey(), false);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        var plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(TestUtils.StatelessPluginWithTrialLicense.class);
        plugins.add(SynchronousWarmingPlugin.class);
        plugins.add(MockRepository.Plugin.class);
        plugins.add(TestTelemetryPlugin.class);
        return plugins;
    }

    public void testSearchNodeMetrics() {
        startMasterAndIndexNode();

        // Create some indices
        final var flushedIndex = createIndexWithNoReplicas("flushed");
        final var notFlushedIndex = createIndexWithNoReplicas("notflushed");

        // Write docs to flushedIndex, flush
        populateIndex(flushedIndex);
        flush(flushedIndex);

        // Write docs to notFlushedIndex, do not flush
        populateIndex(notFlushedIndex);

        // Start a search node, and wait for the search shards to be allocated (this should trigger warming)
        final var searchNode = startSearchNode();
        ensureStableCluster(2);
        setReplicaCount(1, flushedIndex);
        setReplicaCount(1, notFlushedIndex);
        ensureGreen(flushedIndex, notFlushedIndex);

        // The flushed index should warm from the BlobStore
        assertMetricsArePresent(searchNode, BlobCacheMetrics.CachePopulationReason.Warming, CachePopulationSource.BlobStore);

        // The not-flushed index should warm from the indexing node
        assertMetricsArePresent(searchNode, BlobCacheMetrics.CachePopulationReason.Warming, CachePopulationSource.Peer);

        // clear the metrics
        getTestTelemetryPlugin(searchNode).resetMeter();

        // evict everything from the cache
        clearShardCache(findSearchShard(notFlushedIndex));
        clearShardCache(findSearchShard(flushedIndex));

        // assert appropriate cache-miss metrics are published when searching
        executeSearchAndAssertCacheMissMetrics(searchNode, notFlushedIndex, CachePopulationSource.Peer);
        executeSearchAndAssertCacheMissMetrics(searchNode, flushedIndex, CachePopulationSource.BlobStore);

        executeNoMissSearch(searchNode, notFlushedIndex);
        executeNoMissSearch(searchNode, flushedIndex);
    }

    private static void executeSearchAndAssertCacheMissMetrics(
        String searchNode,
        String indexName,
        CachePopulationSource expectedPopulationSource
    ) {
        TestTelemetryPlugin testTelemetryPlugin = getTestTelemetryPlugin(searchNode);
        long reads = collectReadTotal(testTelemetryPlugin);
        long misses = collectMissTotal(testTelemetryPlugin);
        assertThat(misses, lessThanOrEqualTo(reads));

        executeSearch(indexName);

        // Confirm we see cache-miss metrics on the search node
        assertMetricsArePresent(searchNode, BlobCacheMetrics.CachePopulationReason.CacheMiss, expectedPopulationSource);

        long newReads = collectReadTotal(testTelemetryPlugin);
        long newMisses = collectMissTotal(testTelemetryPlugin);
        double newRatio = testTelemetryPlugin.getDoubleAsyncGaugeMeasurement("es.blob_cache.miss.ratio").getLast().getDouble();

        assertThat(newReads, greaterThan(reads));
        assertThat(newMisses, greaterThan(misses));
        assertThat(newMisses, lessThanOrEqualTo(reads));
        assertThat(newRatio, greaterThan(0d));
    }

    private static void executeNoMissSearch(String searchNode, String indexName) {
        TestTelemetryPlugin testTelemetryPlugin = getTestTelemetryPlugin(searchNode);
        long reads = collectReadTotal(testTelemetryPlugin);
        long misses = collectMissTotal(testTelemetryPlugin);
        double ratio = testTelemetryPlugin.getDoubleAsyncGaugeMeasurement("es.blob_cache.miss.ratio").getLast().getDouble();
        assertThat(misses, lessThanOrEqualTo(reads));

        executeSearch(indexName);

        long newReads = collectReadTotal(testTelemetryPlugin);
        long newMisses = collectMissTotal(testTelemetryPlugin);
        double newRatio = testTelemetryPlugin.getDoubleAsyncGaugeMeasurement("es.blob_cache.miss.ratio").getLast().getDouble();

        assertThat(newReads, greaterThan(reads));
        assertThat(newMisses, equalTo(misses));
        assertThat(newRatio, lessThan(ratio));
    }

    /**
     * Resets the meter, triggers a fresh collect, then returns the unattributed
     * {@code es.blob_cache.read.total} gauge.
     */
    private static long collectReadTotal(TestTelemetryPlugin plugin) {
        plugin.resetMeter();
        plugin.collect();
        return plugin.getLongAsyncGaugeMeasurement(BLOB_CACHE_READ_TOTAL).getLast().getLong();
    }

    /**
     * Returns the miss total from the most recent {@link #collectReadTotal} call on the same plugin.
     * Must be called immediately after {@link #collectReadTotal} with no intervening meter mutation.
     */
    private static long collectMissTotal(TestTelemetryPlugin plugin) {
        return plugin.getLongAsyncGaugeMeasurement(BLOB_CACHE_MISS_TOTAL).getLast().getLong();
    }

    private static void executeSearch(String indexName) {
        // Execute a match-all query against the index (should trigger cache-misses)
        safeGet(prepareSearch(indexName).setQuery(matchAllQuery()).setSize(10_000).execute()).decRef();
    }

    public void testWarmingMetricsArePublishedOnIndexNode() {
        // transferring the hollow commit metadata skips the cache warming on the target
        final var indexNodeSettings = Settings.builder().put(TRANSFER_HOLLOW_COMMIT_METADATA_SETTING.getKey(), false).build();
        var originalIndexNode = startMasterAndIndexNode(indexNodeSettings);

        // Create an index
        final String indexName = createIndexWithNoReplicas("index");
        ensureGreen(indexName);

        // Index a bunch of docs, flush
        populateIndex(indexName);
        flush(indexName);

        // Start a second index node
        String otherIndexNode = startIndexNode(indexNodeSettings);
        ensureStableCluster(2);

        // Trigger relocation, wait till it's complete
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", originalIndexNode), indexName);
        ensureGreen(indexName);

        // Confirm we see warming metrics on the newly assigned node
        assertMetricsArePresent(otherIndexNode, BlobCacheMetrics.CachePopulationReason.Warming, CachePopulationSource.BlobStore);
    }

    public void testBypassReadMetrics() {
        startMasterAndIndexNode();
        final var noCacheSearchNode = startSearchNode(
            Settings.builder().put(SHARED_CACHE_SIZE_SETTING.getKey(), ByteSizeValue.ZERO).build()
        );
        final var normalCacheSearchNode = startSearchNode();
        ensureStableCluster(3);

        final String byPassIndexName = randomIdentifier("bypass");
        createIndex(byPassIndexName, indexSettings(1, 1).put("index.routing.allocation.exclude._name", normalCacheSearchNode).build());
        populateIndex(byPassIndexName);

        final String regularIndexName = randomIdentifier("regular");
        createIndex(regularIndexName, indexSettings(1, 1).put("index.routing.allocation.exclude._name", noCacheSearchNode).build());
        populateIndex(regularIndexName);

        clearShardCache(findSearchShard(byPassIndexName));
        clearShardCache(findSearchShard(regularIndexName));

        flush(byPassIndexName, regularIndexName);
        executeSearch(byPassIndexName);
        executeSearch(regularIndexName);

        // No-cache node: all reads bypass the cache
        final var noCacheTelemetry = getTestTelemetryPlugin(noCacheSearchNode);
        long noCacheBypassCount = noCacheTelemetry.getLongCounterMeasurement(BlobCacheMetrics.BLOB_CACHE_BYPASS_READ_TOTAL)
            .stream()
            .mapToLong(Measurement::getLong)
            .sum();
        assertThat(noCacheBypassCount, greaterThan(0L));
        // Bypass reads count as both a read and a miss on the unattributed totals.
        assertThat(collectReadTotal(noCacheTelemetry), equalTo(noCacheBypassCount));
        assertThat(collectMissTotal(noCacheTelemetry), equalTo(noCacheBypassCount));

        // Normal-cache node: reads and misses but no bypass reads
        final var normalCacheTelemetry = getTestTelemetryPlugin(normalCacheSearchNode);
        assertThat(collectReadTotal(normalCacheTelemetry), greaterThan(0L));
        assertThat(collectMissTotal(normalCacheTelemetry), greaterThan(0L));
        long normalCacheBypassCount = normalCacheTelemetry.getLongCounterMeasurement(BlobCacheMetrics.BLOB_CACHE_BYPASS_READ_TOTAL)
            .stream()
            .mapToLong(Measurement::getLong)
            .sum();
        assertThat(normalCacheBypassCount, equalTo(0L));
    }

    private static void assertMetricsArePresent(
        String nodeName,
        BlobCacheMetrics.CachePopulationReason cachePopulationReason,
        CachePopulationSource cachePopulationSource
    ) {
        final TestTelemetryPlugin telemetryPlugin = getTestTelemetryPlugin(nodeName);

        // There is at least one `population.throughput.histogram` measurement
        assertContainsMeasurement(
            telemetryPlugin.getDoubleHistogramMeasurement("es.blob_cache.population.throughput.histogram"),
            cachePopulationReason,
            cachePopulationSource
        );

        // There is at least one `population.bytes.total` measurement
        assertContainsMeasurement(
            telemetryPlugin.getLongCounterMeasurement("es.blob_cache.population.bytes.total"),
            cachePopulationReason,
            cachePopulationSource
        );

        // There is at least one `population.time.total` measurement
        assertContainsMeasurement(
            telemetryPlugin.getLongCounterMeasurement("es.blob_cache.population.time.total"),
            cachePopulationReason,
            cachePopulationSource
        );
    }

    private static TestTelemetryPlugin getTestTelemetryPlugin(String nodeName) {
        return internalCluster().getInstance(PluginsService.class, nodeName)
            .filterPlugins(TestTelemetryPlugin.class)
            .findFirst()
            .orElseThrow();
    }

    private static void assertContainsMeasurement(
        List<Measurement> measurements,
        BlobCacheMetrics.CachePopulationReason cachePopulationReason,
        CachePopulationSource cachePopulationSource
    ) {
        assertTrue(
            "No " + cachePopulationReason + "/" + cachePopulationSource + " metrics found in " + measurements,
            measurements.stream().anyMatch(m -> isMatchingMeasurement(m, cachePopulationReason, cachePopulationSource))
        );
    }

    private static boolean isMatchingMeasurement(
        Measurement measurement,
        BlobCacheMetrics.CachePopulationReason cachePopulationReason,
        CachePopulationSource cachePopulationSource
    ) {
        Map<String, Object> attributes = measurement.attributes();
        return attributes.get(BlobCacheMetrics.CACHE_POPULATION_REASON_ATTRIBUTE_KEY) == cachePopulationReason.name()
            && attributes.get(BlobCacheMetrics.CACHE_POPULATION_SOURCE_ATTRIBUTE_KEY) == cachePopulationSource.name();
    }

    /**
     * Verifies that cache read and miss ages land in the {@link TimeRangeBucket} window matching
     * the {@code @timestamp} values in each index's compound commit.
     *
     * <p>For each bucket a dedicated single-shard index is created whose documents carry a
     * {@code @timestamp} positioned in the middle of that bucket's age window. The compound
     * commit captures the {@code @timestamp} range; the search node stamps cache regions with
     * the range midpoint. After warming, the cache is evicted, a search is issued, and the
     * age histograms should include a sample in that window while the unattributed totals grow.
     * A separate index without {@code @timestamp} mapping exercises the sentinel path where
     * regions receive an {@code UNKNOWN_TIMESTAMP}: totals still increase, but no age is recorded.
     *
     * <p>Timing note: the FifteenMinutes bucket uses a 2-minute-old timestamp, leaving
     * 13 minutes of slack before the age crosses the 15-minute boundary. The full test is
     * expected to complete well within that window on any reasonable CI machine.
     */
    public void testTimestampAgeBuckets() throws Exception {
        startMasterAndIndexNode();
        final String searchNode = startSearchNode();
        ensureStableCluster(2);

        // Capture "now" once. Every per-bucket timestamp is derived from this reference so that
        // test-execution wall-clock drift cannot push a timestamp across a bucket boundary.
        final long nowMillis = System.currentTimeMillis();

        // For each TimeRangeBucket, create an index whose @timestamp sits at the midpoint of
        // that bucket's age window and index two segments' worth of data.
        record BucketCase(TimeRangeBucket bucket, String indexName) {}
        final TimeRangeBucket[] buckets = TimeRangeBucket.values();
        final BucketCase[] cases = new BucketCase[buckets.length];
        startInParallel(buckets.length, i -> {
            final TimeRangeBucket bucket = buckets[i];
            final String indexName = createTimestampedIndex(bucket.label().replace('_', '-'));
            final long docTimestampMillis = nowMillis - midpointAgeMillisForBucket(bucket);
            indexTimestampedSegments(indexName, docTimestampMillis);
            flush(indexName);
            cases[i] = new BucketCase(bucket, indexName);
        });

        // Sentinel path: an index without @timestamp mapping — regions receive UNKNOWN_TIMESTAMP
        // and are omitted from the age histograms.
        final String otherIndexName = "other-" + randomIdentifier();
        assertAcked(
            prepareCreate(
                otherIndexName,
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
                    .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1)
            )
        );
        populateIndex(otherIndexName);
        flush(otherIndexName);

        final List<String> allIndices = new ArrayList<>();
        for (BucketCase c : cases) {
            allIndices.add(c.indexName());
        }
        allIndices.add(otherIndexName);
        ensureGreen(allIndices.toArray(String[]::new));
        // Wait for cache population on the search node to finish. Other pools (management, generic)
        // keep periodic work and would make an all-pools idle wait flake.
        final var searchThreadPool = internalCluster().getInstance(ThreadPool.class, searchNode);
        assertBusy(() -> {
            ThreadPoolStats.Stats stats = searchThreadPool.stats()
                .stats()
                .stream()
                .filter(s -> BlobStoreRepository.STATELESS_SHARD_READ_THREAD_NAME.equals(s.name()))
                .findFirst()
                .orElse(null);
            assertNotNull("missing " + BlobStoreRepository.STATELESS_SHARD_READ_THREAD_NAME + " pool", stats);
            assertEquals(0, stats.active());
            assertEquals(0, stats.queue());
        }, 30L, TimeUnit.SECONDS);

        final TestTelemetryPlugin plugin = getTestTelemetryPlugin(searchNode);

        // For each time-range bucket: evict the search cache, capture current totals, issue a
        // search, then assert both totals grew and the age histograms include a sample in range.
        for (final BucketCase bc : cases) {
            clearShardCache(findSearchShard(bc.indexName()));
            plugin.resetMeter();
            plugin.collect();
            final long readsBefore = plugin.getLongAsyncGaugeMeasurement(BLOB_CACHE_READ_TOTAL).getLast().getLong();
            final long missesBefore = plugin.getLongAsyncGaugeMeasurement(BLOB_CACHE_MISS_TOTAL).getLast().getLong();

            executeSearch(bc.indexName());

            assertThat(
                "read age histogram should include a sample in bucket '" + bc.bucket().label() + "'",
                plugin.getDoubleHistogramMeasurement(BLOB_CACHE_READ_AGE).stream().anyMatch(m -> isAgeInBucket(m.getDouble(), bc.bucket())),
                equalTo(true)
            );
            assertThat(
                "miss age histogram should include a sample in bucket '" + bc.bucket().label() + "'",
                plugin.getDoubleHistogramMeasurement(BLOB_CACHE_MISS_AGE).stream().anyMatch(m -> isAgeInBucket(m.getDouble(), bc.bucket())),
                equalTo(true)
            );

            plugin.collect();
            assertThat(
                "read total should increase after cache eviction + search for bucket '" + bc.bucket().label() + "'",
                plugin.getLongAsyncGaugeMeasurement(BLOB_CACHE_READ_TOTAL).getLast().getLong(),
                greaterThan(readsBefore)
            );
            assertThat(
                "miss total should increase after cache eviction + search for bucket '" + bc.bucket().label() + "'",
                plugin.getLongAsyncGaugeMeasurement(BLOB_CACHE_MISS_TOTAL).getLast().getLong(),
                greaterThan(missesBefore)
            );
        }

        // Sentinel: evict + search and assert totals grew with no age histogram samples.
        clearShardCache(findSearchShard(otherIndexName));
        plugin.resetMeter();
        plugin.collect();
        final long otherReadsBefore = plugin.getLongAsyncGaugeMeasurement(BLOB_CACHE_READ_TOTAL).getLast().getLong();
        final long otherMissesBefore = plugin.getLongAsyncGaugeMeasurement(BLOB_CACHE_MISS_TOTAL).getLast().getLong();

        executeSearch(otherIndexName);

        assertThat("sentinel reads should not record a read age", plugin.getDoubleHistogramMeasurement(BLOB_CACHE_READ_AGE), empty());
        assertThat("sentinel misses should not record a miss age", plugin.getDoubleHistogramMeasurement(BLOB_CACHE_MISS_AGE), empty());

        plugin.collect();
        assertThat(
            "read total should increase after eviction + search of sentinel index",
            plugin.getLongAsyncGaugeMeasurement(BLOB_CACHE_READ_TOTAL).getLast().getLong(),
            greaterThan(otherReadsBefore)
        );
        assertThat(
            "miss total should increase after eviction + search of sentinel index",
            plugin.getLongAsyncGaugeMeasurement(BLOB_CACHE_MISS_TOTAL).getLast().getLong(),
            greaterThan(otherMissesBefore)
        );
    }

    /**
     * Returns the age (in milliseconds) used as the {@code @timestamp} offset for a given bucket.
     * Each value is chosen to sit near the midpoint of the bucket's age window, giving ample slack
     * for test-execution time to pass without crossing a bucket boundary.
     */
    private static long midpointAgeMillisForBucket(TimeRangeBucket bucket) {
        return switch (bucket) {
            // (0, 15 min] — use 2 min; leaves 13 min slack before crossing the 15-min boundary
            case FifteenMinutes -> TimeUnit.MINUTES.toMillis(2);
            // (15 min, 1 hr] — use 37 min; comfortably between the two boundaries
            case OneHour -> TimeUnit.MINUTES.toMillis(37);
            // (1 hr, 12 hr] — use 6 hr; midpoint of the 11-hour window
            case TwelveHours -> TimeUnit.HOURS.toMillis(6);
            // (12 hr, 24 hr] — use 18 hr
            case OneDay -> TimeUnit.HOURS.toMillis(18);
            // (1 day, 3 days] — use 2 days
            case ThreeDays -> TimeUnit.DAYS.toMillis(2);
            // (3 days, 7 days] — use 5 days
            case SevenDays -> TimeUnit.DAYS.toMillis(5);
            // (7 days, 14 days] — use 10 days
            case FourteenDays -> TimeUnit.DAYS.toMillis(10);
            // > 14 days — use 20 days
            case OlderThan14Days -> TimeUnit.DAYS.toMillis(20);
        };
    }

    /**
     * Creates a single-shard, one-replica index with a {@code @timestamp} date field mapping.
     * The search node is already in the cluster, so the replica allocates immediately and
     * {@link SynchronousWarmingPlugin} warms the cache before recovery completes. Automatic
     * refresh is disabled so each explicit {@link #refresh} call produces exactly one Lucene segment.
     */
    private String createTimestampedIndex(String namePrefix) {
        final String indexName = namePrefix + "-" + randomIdentifier();
        assertAcked(
            prepareCreate(
                indexName,
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
                    .put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1)
            ).setMapping("@timestamp", "type=date")
        );
        return indexName;
    }

    /**
     * Indexes two batches of small documents into {@code indexName}, each batch followed by a
     * refresh (producing two Lucene segments). All documents carry {@code @timestamp =
     * timestampMillis} so the compound commit records a {@code TimestampFieldValueRange} whose
     * midpoint equals {@code timestampMillis}. The search node will stamp cache regions for this
     * index with that midpoint, routing reads and misses into the corresponding
     * {@link TimeRangeBucket} age-histogram window.
     */
    private void indexTimestampedSegments(final String indexName, final long timestampMillis) {
        for (int i = 0; i < 2; i++) {
            indexDocs(
                indexName,
                randomIntBetween(100, 300),
                UnaryOperator.identity(),
                null,
                () -> Map.of("@timestamp", timestampMillis, "field", randomAlphaOfLength(32))
            );
            refresh(indexName);
        }
    }

    /**
     * Whether {@code ageHours} falls in {@code bucket}'s exclusive-lower, inclusive-upper window.
     * {@link TimeRangeBucket#FifteenMinutes} also includes negative (future) ages;
     * {@link TimeRangeBucket#OlderThan14Days} is the overflow bucket above 14 days.
     */
    private static boolean isAgeInBucket(double ageHours, TimeRangeBucket bucket) {
        List<Double> bounds = TimeRangeBucket.histogramHourBoundaries();
        double upper = bounds.get(bucket.ordinal());
        double lower = bucket.ordinal() == 0 ? Double.NEGATIVE_INFINITY : bounds.get(bucket.ordinal() - 1);
        return ageHours > lower && ageHours <= upper;
    }

    /**
     * Makes recovery warming synchronous so that warming completes before shard recovery finishes.
     * This prevents a race where CacheMiss reads from the search engine opening the shard populate the
     * cache before warming tasks run, causing warming to find no gaps and record no metrics.
     */
    public static class SynchronousWarmingPlugin extends TestUtils.StatelessPluginWithTrialLicense {

        public SynchronousWarmingPlugin(Settings settings) {
            super(settings);
        }

        @Override
        protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
            StatelessSharedBlobCacheService cacheService,
            ThreadPool threadPool,
            TelemetryProvider telemetryProvider,
            ClusterSettings clusterSettings,
            SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
        ) {
            return new SharedBlobCacheWarmingService(
                cacheService,
                threadPool,
                telemetryProvider,
                clusterSettings,
                searchRecoveryTimeoutCalculationService
            ) {
                @Override
                protected void warmCacheForShardOpen(
                    WarmingType type,
                    IndexShard indexShard,
                    StatelessCompoundCommit commit,
                    BlobStoreCacheDirectory directory,
                    boolean preWarmForIdLookup,
                    BooleanSupplier recoveryCancelled,
                    ActionListener<Void> listener
                ) {
                    var subscribableListener = new SubscribableListener<Void>();
                    super.warmCacheForShardOpen(
                        type,
                        indexShard,
                        commit,
                        directory,
                        preWarmForIdLookup,
                        recoveryCancelled,
                        subscribableListener
                    );
                    safeAwait(subscribableListener);
                    subscribableListener.addListener(listener);
                }

                @Override
                protected void warmSearchCacheOffline(
                    IndexShard indexShard,
                    StatelessCompoundCommit commit,
                    BlobStoreCacheDirectory directory,
                    WarmingRatioProvider warmingRatioProvider,
                    @Nullable Map<BccBlob, WarmTarget> endTargetsToWarm,
                    BooleanSupplier recoveryCancelled,
                    ActionListener<Void> listener
                ) {
                    var subscribableListener = new SubscribableListener<Void>();
                    super.warmSearchCacheOffline(
                        indexShard,
                        commit,
                        directory,
                        warmingRatioProvider,
                        endTargetsToWarm,
                        recoveryCancelled,
                        subscribableListener
                    );
                    safeAwait(subscribableListener);
                    subscribableListener.addListener(listener);
                }
            };
        }
    }
}
